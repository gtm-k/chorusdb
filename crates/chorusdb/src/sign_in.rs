//! Signing in to a private bucket.
//!
//! A bucket that is not open to everyone answers a request only if it is
//! signed with a key the bucket's owner has given out. This module puts
//! that signature on the requests [`crate::web`] sends, in the way S3 and
//! the stores that work like it ask for ("AWS Signature Version 4").
//!
//! ## Whose key it is
//!
//! Each machine signs in with its own key, and the key stays on it. The
//! swarm hands its nodes the bucket's address and the word that signing in
//! is needed, never a key. The secret half is not sent to the bucket
//! either: a signature is worked out from it, and is good for that one
//! request, to that one host, for some minutes.
//!
//! A node signs in only when whoever starts it says so (`--sign-in`). The
//! address comes from the swarm, and this machine's key should not be used
//! at an address its owner has not agreed to.
//!
//! ## Where the key is read from
//!
//! From where other S3 tools read it, in this order:
//!
//! 1. The environment variables `AWS_ACCESS_KEY_ID`,
//!    `AWS_SECRET_ACCESS_KEY` and, for a key that runs out,
//!    `AWS_SESSION_TOKEN`.
//! 2. The file `~/.aws/credentials` (or the one `AWS_SHARED_CREDENTIALS_FILE`
//!    names), the part called `default` (or as `AWS_PROFILE` says). The file
//!    is read again for every request, so a key that another tool renews
//!    there is used from then on.
//!
//! Nothing else is tried: no single sign-on, and no key from the cloud
//! machine this runs on.
//!
//! ## What is written here and what is not
//!
//! The hashing (SHA-256, HMAC) is done by the `rustls` library, which the
//! program needs for `https://` anyway. What is written here is which text
//! is hashed, as Amazon's documents describe it. The tests hold it against
//! the examples in those documents and against Amazon's own library.

use std::fmt;
use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use rustls::crypto::hash::Hash as Hasher;
use rustls::crypto::tls13::{Hkdf, OkmBlock};
use rustls::SupportedCipherSuite;

use crate::web::{escaped, unescaped};

/// The region most stores that work like S3 answer to when they have none.
const USUAL_REGION: &str = "us-east-1";
/// Longest key, token or region taken. (Session tokens have no fixed
/// length; they are around a kilobyte or two.)
const MAX_FIELD: usize = 8 * 1024;

/// A key to a bucket.
#[derive(Clone, PartialEq, Eq)]
struct Key {
    /// The half that is sent along, and says whose key it is.
    id: String,
    /// The half that never leaves this machine.
    secret: String,
    /// What a key that runs out comes with.
    session: Option<String>,
}

/// Where the key is.
#[derive(Clone, PartialEq, Eq)]
enum Kept {
    /// Read from the environment when this program started.
    Here(Key),
    /// In a file, to be read for every request.
    File { path: PathBuf, part: String },
}

/// How this machine signs in to a private bucket.
///
/// It has no way to print its key: `{:?}` says where the key is kept.
#[derive(Clone, PartialEq, Eq)]
pub struct SignIn {
    kept: Kept,
    region: String,
}

impl fmt::Debug for SignIn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SignIn(a key from {}, region {})", self.key_from(), self.region)
    }
}

/// Lines to add to a request, each a name and a value.
type Lines = Vec<(&'static str, String)>;

impl SignIn {
    /// Sign in at `host` with this machine's own key.
    ///
    /// `region` is the part of the world the bucket is in, as its owner
    /// calls it. `None`: as the host's name says, else as `AWS_REGION` or
    /// `AWS_DEFAULT_REGION` says, else `us-east-1`.
    ///
    /// Ensures: on `Ok`, a key was there at the time of the call.
    pub fn from_this_machine(host: &str, region: Option<&str>) -> Result<SignIn, String> {
        SignIn::from(host, region, &|name| std::env::var(name).ok())
    }

    /// As [`SignIn::from_this_machine`], with `env` in place of the
    /// environment.
    fn from(host: &str, region: Option<&str>, env: &dyn Fn(&str) -> Option<String>) -> Result<SignIn, String> {
        let set = |name: &str| env(name).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let region = region
            .map(str::to_string)
            .or_else(|| region_of(host))
            .or_else(|| set("AWS_REGION"))
            .or_else(|| set("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| USUAL_REGION.to_string());
        check_region(&region)?;
        let kept = match (set("AWS_ACCESS_KEY_ID"), set("AWS_SECRET_ACCESS_KEY")) {
            (Some(id), Some(secret)) => {
                let key = Key { id, secret, session: set("AWS_SESSION_TOKEN") };
                key.check().map_err(|why| format!("the key in the environment cannot be used: {why}"))?;
                Kept::Here(key)
            }
            (None, None) => {
                let path = match set("AWS_SHARED_CREDENTIALS_FILE") {
                    Some(path) => PathBuf::from(path),
                    None => match set("HOME") {
                        Some(home) => PathBuf::from(home).join(".aws").join("credentials"),
                        None => return Err(NO_KEY.to_string()),
                    },
                };
                Kept::File { path, part: set("AWS_PROFILE").unwrap_or_else(|| "default".to_string()) }
            }
            _ => {
                return Err("only one of AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY is set in the environment: \
                     a key needs both"
                    .to_string())
            }
        };
        let sign_in = SignIn { kept, region };
        sign_in.key()?;
        Ok(sign_in)
    }

    /// Where the key is read from, in words. Says nothing of the key.
    pub fn key_from(&self) -> String {
        match &self.kept {
            Kept::Here(_) => "the environment".to_string(),
            Kept::File { path, part } => format!("{} [{part}]", path.display()),
        }
    }

    /// The region requests are signed for.
    pub fn region(&self) -> &str {
        &self.region
    }

    /// The key as it is now.
    fn key(&self) -> Result<Key, String> {
        match &self.kept {
            Kept::Here(key) => Ok(key.clone()),
            Kept::File { path, part } => {
                let text = match fs::read_to_string(path) {
                    Ok(text) => text,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(NO_KEY.to_string()),
                    Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
                };
                let key = key_in(&text, part)
                    .ok_or_else(|| format!("{} has no key under [{part}], so {NO_KEY}", path.display()))?;
                key.check().map_err(|why| format!("the key in {} cannot be used: {why}", path.display()))?;
                Ok(key)
            }
        }
    }

    /// The lines that sign a `GET` for `target` (a path, and a `?` part if
    /// there is one) at `host`, for the bytes `range` names if it is given.
    ///
    /// Requires: `target` is what [`plain_target`] gives, and is what is
    /// sent; `host` and `range` are what is sent as `Host` and `Range`.
    /// Ensures: no line holds the secret half of the key.
    pub fn lines(&self, now: SystemTime, host: &str, target: &str, range: Option<&str>) -> Result<Lines, String> {
        let key = self.key()?;
        let seconds = now.duration_since(UNIX_EPOCH).map_err(|_| "this machine's clock is before 1970")?.as_secs();
        Ok(signed(&key, &self.region, seconds, host, target, range))
    }
}

/// What to say when there is no key.
const NO_KEY: &str = "this machine has no key to sign in with: set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, \
                      or put a key in ~/.aws/credentials (`aws configure` does that)";

impl Key {
    /// Nothing that would break out of the line it is sent in.
    fn check(&self) -> Result<(), String> {
        let fits = |text: &str| text.len() <= MAX_FIELD && text.bytes().all(|b| b.is_ascii_graphic());
        if !fits(&self.id) || self.id.contains(['/', ',']) {
            return Err("its id has a character no id has".into());
        }
        if !fits(&self.secret) {
            return Err("its secret has a character no secret has".into());
        }
        if !self.session.as_deref().is_none_or(fits) {
            return Err("its session token has a character no token has".into());
        }
        Ok(())
    }
}

/// `Err` if `region` cannot be the name of a region. It is sent in every
/// request and may have come from the swarm.
pub fn check_region(region: &str) -> Result<(), String> {
    let fits = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_';
    if region.is_empty() || region.len() > 64 || !region.bytes().all(fits) {
        return Err(format!("{region:?} is not the name of a region (such as eu-west-1)"));
    }
    Ok(())
}

/// The region a bucket's host name gives away: Amazon's names say it.
fn region_of(host: &str) -> Option<String> {
    let host = host.to_ascii_lowercase();
    let name = host.strip_suffix(".amazonaws.com").or_else(|| host.strip_suffix(".amazonaws.com.cn"))?;
    let looks_like_one = |s: &str| s.contains('-') && s.ends_with(|c: char| c.is_ascii_digit());
    let last = name.rsplit('.').next().unwrap_or(name);
    if last == "s3" {
        // The oldest address, with no region in it.
        return Some(USUAL_REGION.to_string());
    }
    // `s3.eu-west-1`, or in the older way `s3-eu-west-1`.
    let region = last.strip_prefix("s3-").unwrap_or(last);
    looks_like_one(region).then(|| region.to_string())
}

/// The key under `[part]` in a file laid out like `~/.aws/credentials`.
fn key_in(text: &str, part: &str) -> Option<Key> {
    let (mut id, mut secret, mut session) = (None, None, None);
    let mut inside = false;
    for line in text.lines().map(str::trim) {
        if line.starts_with(['#', ';']) {
            continue;
        }
        if let Some(name) = line.strip_prefix('[') {
            inside = name.split(']').next().map(str::trim) == Some(part);
            continue;
        }
        let Some((name, value)) = line.split_once('=').filter(|_| inside) else { continue };
        let value = Some(value.trim().to_string()).filter(|v| !v.is_empty());
        match name.trim().to_ascii_lowercase().as_str() {
            "aws_access_key_id" => id = value,
            "aws_secret_access_key" => secret = value,
            "aws_session_token" => session = value,
            _ => {}
        }
    }
    Some(Key { id: id?, secret: secret?, session })
}

/// `target` written the one way a signed request may have it: every byte
/// that is not a letter, a digit or one of `-._~` (or a `/` of the path) as
/// `%XX`, and the parts after the `?` in order.
///
/// The server works the signature out again from the request it gets, in
/// this form. Sending the request in it leaves nothing to get wrong.
///
/// Ensures: the result names the same file and asks the same question.
/// `None` if `target` has a `%` that means nothing.
pub fn plain_target(target: &str) -> Option<String> {
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (target, None),
    };
    let path = escaped(&unescaped(path)?, b"-._~/");
    let Some(query) = query else { return Some(path) };
    let mut parts = Vec::new();
    for part in query.split('&').filter(|part| !part.is_empty()) {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        parts.push((escaped(&unescaped(name)?, b"-._~"), escaped(&unescaped(value)?, b"-._~")));
    }
    parts.sort();
    let parts: Vec<String> = parts.into_iter().map(|(name, value)| format!("{name}={value}")).collect();
    Some(format!("{path}?{}", parts.join("&")))
}

/// SHA-256 and HMAC-SHA-256, from the library that does TLS.
fn hashing() -> (&'static dyn Hasher, &'static dyn Hkdf) {
    match rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256 {
        SupportedCipherSuite::Tls13(suite) => (suite.common.hash_provider, suite.hkdf_provider),
        #[allow(unreachable_patterns)] // there are other kinds, and this is not one
        _ => unreachable!("TLS13_AES_128_GCM_SHA256 is a TLS 1.3 suite"),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn sha256(bytes: &[u8]) -> Vec<u8> {
    hashing().0.hash(bytes).as_ref().to_vec()
}

/// HMAC-SHA-256 of `text` under `key`.
fn hmac(key: &[u8], text: &[u8]) -> Vec<u8> {
    // The library takes keys of up to 64 bytes here. By the definition of
    // HMAC (RFC 2104, section 2) a longer one stands for its own hash.
    let short = if key.len() > OkmBlock::MAX_LEN { sha256(key) } else { key.to_vec() };
    hashing().1.hmac_sign(&OkmBlock::new(&short), text).as_ref().to_vec()
}

/// `seconds` since 1970 as `20130524T000000Z`.
fn written(seconds: u64) -> String {
    let (days, rest) = (seconds / 86_400, seconds % 86_400);
    // Years counted from March, so that a leap day comes last: 400 of them
    // have 146,097 days (Howard Hinnant's `civil_from_days`).
    let days = days + 719_468;
    let (era, day_of_era) = (days / 146_097, days % 146_097);
    let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let year = era * 400 + year_of_era + u64::from(month <= 2);
    format!("{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z", rest / 3600, rest / 60 % 60, rest % 60)
}

/// The lines that sign a `GET` made at `seconds` since 1970.
fn signed(key: &Key, region: &str, seconds: u64, host: &str, target: &str, range: Option<&str>) -> Lines {
    let when = written(seconds);
    let day = &when[..8];
    let nothing = hex(&sha256(b"")); // a GET has no body
    let mut lines: Lines = vec![("x-amz-content-sha256", nothing.clone()), ("x-amz-date", when.clone())];
    if let Some(session) = &key.session {
        lines.push(("x-amz-security-token", session.clone()));
    }

    // 1. The request, as one text: what is asked for, and the lines the
    //    signature vouches for, in alphabetical order.
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut vouched = vec![("host", host.to_string())];
    vouched.extend(range.map(|range| ("range", range.to_string())));
    vouched.extend(lines.iter().cloned());
    let names: Vec<&str> = vouched.iter().map(|(name, _)| *name).collect();
    let names = names.join(";");
    let mut request = format!("GET\n{path}\n{query}\n");
    for (name, value) in &vouched {
        request.push_str(&format!("{name}:{value}\n"));
    }
    request.push_str(&format!("\n{names}\n{nothing}"));

    // 2. What is signed: when, for which region, and that text's hash.
    let scope = format!("{day}/{region}/s3/aws4_request");
    let text = format!("AWS4-HMAC-SHA256\n{when}\n{scope}\n{}", hex(&sha256(request.as_bytes())));

    // 3. The key it is signed with is made from the secret, and is good for
    //    one day, one region and one service.
    let mut with = format!("AWS4{}", key.secret).into_bytes();
    for part in [day, region, "s3", "aws4_request"] {
        with = hmac(&with, part.as_bytes());
    }
    let signature = hex(&hmac(&with, text.as_bytes()));
    lines.push((
        "Authorization",
        format!("AWS4-HMAC-SHA256 Credential={}/{scope},SignedHeaders={names},Signature={signature}", key.id),
    ));
    lines
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// The key of the examples in Amazon's documents. It opens nothing.
    pub(crate) const EXAMPLE_ID: &str = "AKIAIOSFODNN7EXAMPLE";
    pub(crate) const EXAMPLE_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

    fn example() -> Key {
        Key { id: EXAMPLE_ID.into(), secret: EXAMPLE_SECRET.into(), session: None }
    }

    /// A way of signing in with `secret`, for the tests of other modules.
    pub(crate) fn sign_in_with(secret: &str) -> SignIn {
        let key = Key { id: EXAMPLE_ID.into(), secret: secret.into(), session: None };
        SignIn { kept: Kept::Here(key), region: "eu-west-1".into() }
    }

    fn signature(lines: &Lines) -> &str {
        let (_, value) = lines.iter().find(|(name, _)| *name == "Authorization").unwrap();
        value.rsplit_once("Signature=").unwrap().1
    }

    /// Midnight, 24 May 2013, UTC: when the examples were signed.
    const THEN: u64 = 1_369_353_600;

    /// An environment that says what `pairs` say.
    fn env<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        let pairs: BTreeMap<&str, &str> = pairs.iter().copied().collect();
        move |name| pairs.get(name).map(|value| value.to_string())
    }

    #[test]
    fn requests_are_signed_as_in_the_examples_of_amazons_documents() {
        // "Examples: Signature Calculations in AWS Signature Version 4",
        // Amazon S3 API reference: the three examples that are a GET.
        let host = "examplebucket.s3.amazonaws.com";
        let sign = |target: &str, range| signed(&example(), "us-east-1", THEN, host, target, range);

        let lines = sign("/test.txt", Some("bytes=0-9"));
        assert_eq!(
            lines,
            [
                (
                    "x-amz-content-sha256",
                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string()
                ),
                ("x-amz-date", "20130524T000000Z".to_string()),
                (
                    "Authorization",
                    "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,\
                     SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,\
                     Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
                        .to_string()
                ),
            ]
        );
        assert_eq!(
            signature(&sign("/?lifecycle=", None)),
            "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"
        );
        assert_eq!(
            signature(&sign("/?max-keys=2&prefix=J", None)),
            "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
        );
    }

    /// The signatures here were made with Amazon's own library for Python
    /// (botocore 1.45.11, `S3SigV4Auth`): a secret longer than the 64 bytes
    /// HMAC takes at once, a session token, names that need escaping, and
    /// the second page of a list, each on a day that is easy to get wrong.
    #[test]
    fn requests_are_signed_as_amazons_own_library_signs_them() {
        let long = Key { secret: "0123456789abcdef".repeat(4), ..example() };
        let target = plain_target("/lake/year=2024/a%20b+c.parquet").unwrap();
        assert_eq!(target, "/lake/year%3D2024/a%20b%2Bc.parquet");
        let range = Some("bytes=1048576-2097151");
        let lines = signed(&long, "auto", 1_798_675_199, "abc.r2.cloudflarestorage.com", &target, range);
        assert_eq!(signature(&lines), "bd441cbe370eafcbde8527c04a54687c91ad82f589f6028d60f7567edc472cf4");

        let passing = Key { session: Some("FwoGZXIvYXdzEXAMPLE//token+==".into()), ..example() };
        let target = plain_target("/lake/n%C3%A9~(x).csv").unwrap();
        let lines = signed(&passing, "eu-west-1", 1_709_210_096, "127.0.0.1:9000", &target, None);
        assert_eq!(signature(&lines), "429b0bed6f621ff8ade25c04b3d1943282613ea2b17058d0fda5974e6b7e4701");
        assert!(lines.contains(&("x-amz-security-token", "FwoGZXIvYXdzEXAMPLE//token+==".to_string())));

        let target = plain_target("/?list-type=2&prefix=year%3D2024%2F&continuation-token=a%2Fb%3D").unwrap();
        let host = "b.s3.eu-west-1.amazonaws.com";
        let lines = signed(&example(), "eu-west-1", 951_782_400, host, &target, None);
        assert_eq!(signature(&lines), "b6c19ea293139969736c529391154b5926e5668108e92293eb5d29e9dc419bb5");
    }

    #[test]
    fn dates_are_written_as_the_calendar_has_them() {
        for (seconds, text) in [
            (0, "19700101T000000Z"),
            (951_782_400, "20000229T000000Z"),
            (1_709_210_096, "20240229T123456Z"),
            (1_798_675_199, "20261230T235959Z"),
            (4_102_444_799, "20991231T235959Z"),
        ] {
            assert_eq!(written(seconds), text);
        }
    }

    #[test]
    fn a_target_is_written_one_way_only() {
        assert_eq!(plain_target("/a%2fb/c").as_deref(), Some("/a/b/c"));
        assert_eq!(plain_target("/a'(b)!*").as_deref(), Some("/a%27%28b%29%21%2A"));
        assert_eq!(plain_target("/?prefix=&list-type=2").as_deref(), Some("/?list-type=2&prefix="));
        assert_eq!(plain_target("/?uploads").as_deref(), Some("/?uploads="));
        assert_eq!(plain_target("/50%"), None);
        assert_eq!(plain_target("/%zz"), None);
    }

    #[test]
    fn a_region_is_read_from_the_host_then_the_environment() {
        for (host, region) in [
            ("s3.amazonaws.com", Some("us-east-1")),
            ("bucket.s3.amazonaws.com", Some("us-east-1")),
            ("bucket.with.dots.s3.eu-west-1.amazonaws.com", Some("eu-west-1")),
            ("s3-eu-west-1.amazonaws.com", Some("eu-west-1")),
            ("Bucket.S3.dualstack.ap-south-2.amazonaws.com", Some("ap-south-2")),
            ("bucket.s3.cn-north-1.amazonaws.com.cn", Some("cn-north-1")),
            ("bucket.s3-accelerate.amazonaws.com", None),
            ("abc.r2.cloudflarestorage.com", None),
            ("127.0.0.1", None),
            ("amazonaws.com.example", None),
        ] {
            assert_eq!(region_of(host).as_deref(), region, "{host}");
        }
        let key = [("AWS_ACCESS_KEY_ID", "id"), ("AWS_SECRET_ACCESS_KEY", "secret"), ("AWS_REGION", "eu-north-1")];
        let region = |host, named| SignIn::from(host, named, &env(&key)).map(|s| s.region().to_string());
        assert_eq!(region("minio.example", None).unwrap(), "eu-north-1");
        assert_eq!(region("b.s3.eu-west-1.amazonaws.com", None).unwrap(), "eu-west-1");
        assert_eq!(region("b.s3.eu-west-1.amazonaws.com", Some("auto")).unwrap(), "auto");
        let plain = SignIn::from("minio.example", None, &env(&key[..2])).unwrap();
        assert_eq!(plain.region(), "us-east-1");
        // It goes into every request: nothing that could add a line to one.
        for bad in ["", "eu west", "a/b", "x\r\nHost: other", "EU"] {
            assert!(region("minio.example", Some(bad)).unwrap_err().contains("region"), "{bad:?}");
        }
    }

    #[test]
    fn a_key_is_found_where_other_tools_keep_it_and_a_renewed_one_is_used_at_once() {
        let folder = crate::disk::tests::scratch("sign-in");
        let home = folder.to_str().unwrap().to_string();
        let file = folder.join(".aws").join("credentials");
        let at_home = [("HOME", home.as_str())];
        let find = |pairs: &[(&str, &str)]| SignIn::from("host", None, &env(pairs));

        let why = find(&at_home).unwrap_err();
        assert!(why.contains("AWS_ACCESS_KEY_ID") && why.contains("aws configure"), "{why}");
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        let text = "# keys\n[default]\naws_access_key_id = first\naws_secret_access_key=s1=\n\n\
                    [ work ]\nregion = nowhere\nAWS_ACCESS_KEY_ID=second\naws_secret_access_key = s2\naws_session_token = t2\n\
                    [half]\naws_access_key_id = third\n";
        fs::write(&file, text).unwrap();
        let first = Key { id: "first".into(), secret: "s1=".into(), session: None };
        let second = Key { id: "second".into(), secret: "s2".into(), session: Some("t2".into()) };
        let sign_in = find(&at_home).unwrap();
        assert!(sign_in.key().unwrap() == first);
        let work = find(&[at_home[0], ("AWS_PROFILE", "work")]).unwrap();
        assert!(work.key().unwrap() == second);
        assert!(find(&[at_home[0], ("AWS_PROFILE", "half")]).unwrap_err().contains("[half]"));
        assert!(find(&[at_home[0], ("AWS_PROFILE", "other")]).unwrap_err().contains("[other]"));

        // The environment comes first, and half a key there is an error, not
        // a reason to use another key than the one meant.
        let here = [at_home[0], ("AWS_ACCESS_KEY_ID", "e"), ("AWS_SECRET_ACCESS_KEY", "s"), ("AWS_SESSION_TOKEN", "")];
        assert!(find(&here).unwrap().key().unwrap() == Key { id: "e".into(), secret: "s".into(), session: None });
        assert!(find(&here[..2]).unwrap_err().contains("needs both"));
        let broken = [("AWS_ACCESS_KEY_ID", "e\r\nX: y"), ("AWS_SECRET_ACCESS_KEY", "s")];
        assert!(find(&broken).unwrap_err().contains("cannot be used"));

        // Another tool renews the key: the next request is signed with it.
        fs::write(&file, text.replace("first", "renewed")).unwrap();
        assert_eq!(sign_in.key().unwrap().id, "renewed");
        fs::remove_file(&file).unwrap();
        assert!(sign_in.lines(UNIX_EPOCH, "host", "/", None).is_err());
    }

    #[test]
    fn the_secret_shows_up_nowhere() {
        let key =
            [("AWS_ACCESS_KEY_ID", "the-id"), ("AWS_SECRET_ACCESS_KEY", "the-secret"), ("AWS_SESSION_TOKEN", "tok")];
        let sign_in = SignIn::from("host", None, &env(&key)).unwrap();
        let lines = sign_in.lines(UNIX_EPOCH, "host", "/a", None).unwrap();
        for text in [format!("{sign_in:?}"), sign_in.key_from(), format!("{lines:?}")] {
            assert!(!text.contains("the-secret"), "{text}");
        }
        assert!(!format!("{sign_in:?}").contains("the-id"));
        // Nor in what is said about a key that cannot be used.
        let bad = [("AWS_ACCESS_KEY_ID", "the-id"), ("AWS_SECRET_ACCESS_KEY", "the secret")];
        assert!(!SignIn::from("host", None, &env(&bad)).unwrap_err().contains("the secret"));
    }
}
