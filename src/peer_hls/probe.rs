//! Probe the first audio rendition through the same pinned fetcher as the
//! decoder. A one-use cache avoids repeating a signed entry request or
//! downloading the sampled transport segment twice.
use super::*;
use std::{collections::HashMap, sync::Mutex, time::Instant};
pub(super) struct Sample {
    when: Instant,
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}
#[derive(Default)]
pub(super) struct Cache(Mutex<HashMap<String, Sample>>);
impl Cache {
    pub fn take(&self, key: &str) -> Option<Response> {
        let mut cache = self.0.lock().ok()?;
        cache.retain(|_, s| s.when.elapsed() < Duration::from_secs(6));
        let sample = cache.remove(key)?;
        let mut response = Response::new(Body::from(sample.body));
        *response.status_mut() = sample.status;
        *response.headers_mut() = sample.headers;
        Some(response)
    }
}
impl PeerHls {
    async fn sample(&self, url: &str) -> Result<Bytes, ()> {
        let f = if url.starts_with(&self.fetcher.local) {
            &self.fetcher
        } else {
            &self.audio.as_ref().ok_or(())?.fetcher
        };
        let key = url
            .strip_prefix(&f.local)
            .ok_or(())?
            .split_once('/')
            .ok_or(())?
            .0;
        let slot = f.slots.clone().try_acquire_owned().map_err(|_| ())?;
        let response = fetch(f, key, &HeaderMap::new(), slot).await;
        let sample = match response {
            Ok(response) => {
                let (parts, body) = response.into_parts();
                let bytes = axum::body::to_bytes(body, 32 * 1024 * 1024)
                    .await
                    .map_err(|_| ())?;
                Sample {
                    when: Instant::now(),
                    status: parts.status,
                    headers: parts.headers,
                    body: bytes,
                }
            }
            Err(()) => Sample {
                when: Instant::now(),
                status: StatusCode::BAD_GATEWAY,
                headers: HeaderMap::new(),
                body: Bytes::new(),
            },
        };
        let result = if sample.status.is_success() {
            Ok(sample.body.clone())
        } else {
            Err(())
        };
        if sample.body.len() <= 4 * 1024 * 1024 {
            f.samples
                .0
                .lock()
                .map_err(|_| ())?
                .insert(key.to_string(), sample);
        }
        result
    }
    async fn probe(&self) -> Result<bool, ()> {
        let mut url = self.url.clone();
        for _ in 0..3 {
            let document = self.sample(&url).await?;
            let s = std::str::from_utf8(&document).map_err(|_| ())?;
            if !s.starts_with("#EXTM3U") {
                return Err(());
            }
            if s.contains("#EXT-X-MAP:") {
                return Ok(false);
            }
            if s.contains("#EXT-X-STREAM-INF:") {
                if let Some(audio) = s
                    .lines()
                    .filter_map(|l| l.strip_prefix("#EXT-X-MEDIA:"))
                    .find(|a| {
                        modern::attribute(a, "TYPE") == Some("AUDIO")
                            && modern::attribute(a, "URI").is_some()
                    })
                {
                    url = modern::attribute(audio, "URI")
                        .ok_or(())?
                        .trim_matches('"')
                        .to_owned();
                } else {
                    url = s
                        .lines()
                        .find(|s| !s.is_empty() && !s.starts_with('#'))
                        .ok_or(())?
                        .to_owned();
                }
                continue;
            }
            if s.contains("#EXT-X-BYTERANGE:") || s.contains("METHOD=AES-128") {
                return Ok(false);
            }
            let segment = s
                .lines()
                .filter(|s| !s.is_empty() && !s.starts_with('#'))
                .rev()
                .nth(2)
                .or_else(|| s.lines().find(|s| !s.is_empty() && !s.starts_with('#')))
                .ok_or(())?;
            let data = self.sample(segment).await?;
            if data.first() == Some(&0xff) && data.get(1).is_some_and(|b| b & 0xf6 == 0xf0) {
                return Ok(true);
            }
            let mut probe = crate::ts_profile::Probe::default();
            probe.push(&data[..data.len().min(65536)]);
            return probe.audio.map(|a| a == Some(0x0f)).ok_or(());
        }
        Err(())
    }
    pub(crate) async fn adts_audio(&self) -> bool {
        tokio::time::timeout(Duration::from_secs(4), self.probe())
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(false)
    }
}
