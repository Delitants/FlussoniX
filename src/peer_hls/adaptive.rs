//! A single HLS clock for explicitly paired inputs and DASH adaptations.
use super::*;
use std::time::Instant;
use tokio::sync::Mutex;

#[derive(Default)]
pub(super) struct State {
    snapshot: Option<(Instant, dash::Snapshot)>,
    clocks: [dash::Clock; 2],
}
#[derive(Clone)]
pub(super) enum Source {
    Dash,
    Pair(Box<Fetcher>),
}
pub(super) struct Adaptive {
    pub source: Source,
    pub state: Mutex<State>,
}
async fn document(f: &Fetcher) -> Result<(Url, Bytes), ()> {
    let mut response = request(f, &f.origin, &HeaderMap::new()).await?;
    if response.status() != StatusCode::OK {
        return Err(());
    }
    let mut body = BytesMut::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
        if body.len() + chunk.len() > 1024 * 1024 {
            return Err(());
        }
        body.extend_from_slice(&chunk);
    }
    Ok((response.url().clone(), body.freeze()))
}
struct Window<'a> {
    lines: Vec<&'a str>,
    ends: Vec<(usize, i64)>,
    dated: bool,
}
impl<'a> Window<'a> {
    fn parse(s: &'a str) -> Result<Self, ()> {
        let lines: Vec<_> = s.lines().collect();
        if lines.first() != Some(&"#EXTM3U") {
            return Err(());
        }
        let mut ends = Vec::new();
        let mut t = 0i64;
        let mut dated = false;
        let mut duration = None;
        for (i, line) in lines.iter().enumerate() {
            if let Some(value) = line.strip_prefix("#EXT-X-PROGRAM-DATE-TIME:") {
                t = chrono::DateTime::parse_from_rfc3339(value)
                    .map_err(|_| ())?
                    .timestamp_micros();
                dated = true;
            } else if let Some(value) = line.strip_prefix("#EXTINF:") {
                let d = value
                    .split(',')
                    .next()
                    .unwrap()
                    .parse::<f64>()
                    .map_err(|_| ())?;
                if !(0.000001..=3600.).contains(&d) {
                    return Err(());
                }
                duration = Some((d * 1_000_000.).round() as i64);
            } else if !line.starts_with('#') && !line.is_empty() {
                t = t.checked_add(duration.take().ok_or(())?).ok_or(())?;
                ends.push((i, t));
            }
        }
        if ends.is_empty() {
            return Err(());
        }
        Ok(Self { lines, ends, dated })
    }
    fn through(&self, idx: usize) -> String {
        let mut out = self.lines[..=self.ends[idx].0].join("\n");
        out.push('\n');
        if self.lines.contains(&"#EXT-X-ENDLIST") {
            out.push_str("#EXT-X-ENDLIST\n")
        }
        out
    }
}
// A rendition can advance one or more fragments before its companion.
// Expose the last common live edge. Leave segment timestamps and media
// sequence numbers (including implicit IVs) intact for the HLS demuxer.
fn align(v: &str, a: &str) -> Result<(String, String), ()> {
    let video = Window::parse(v)?;
    let audio = Window::parse(a)?;
    let mut i = video.ends.len() - 1;
    let mut j = audio.ends.len() - 1;
    if video.dated && audio.dated {
        loop {
            let vt = video.ends[i].1;
            let at = audio.ends[j].1;
            if vt.abs_diff(at) <= 100_000 {
                break;
            }
            if vt > at {
                i = i.checked_sub(1).ok_or(())?
            } else {
                j = j.checked_sub(1).ok_or(())?
            }
        }
    }
    Ok((video.through(i), audio.through(j)))
}
async fn pair(v: &Fetcher, a: &Fetcher) -> Result<dash::Snapshot, ()> {
    let ((vb, video), (ab, audio)) = tokio::try_join!(document(v), document(a))?;
    let video = v
        .modern
        .normalize(&vb, std::str::from_utf8(&video).map_err(|_| ())?)?;
    let audio = a
        .modern
        .normalize(&ab, std::str::from_utf8(&audio).map_err(|_| ())?)?;
    let (video, audio) = align(&video, &audio)?;
    let master = format!(
        "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"default\",DEFAULT=YES,AUTOSELECT=YES,URI=\"{}audio/resource.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=1000000,AUDIO=\"a\"\n{}video/resource.m3u8\n",
        v.local, v.local
    );
    Ok(dash::Snapshot {
        master: master.into(),
        video: Some(rewrite(v, &vb, &video)?),
        audio: Some(rewrite(a, &ab, &audio)?),
    })
}
impl Adaptive {
    pub async fn get(&self, f: &Fetcher, part: &str) -> Result<Response, ()> {
        let mut state = self.state.lock().await;
        if state
            .snapshot
            .as_ref()
            .is_none_or(|(when, _)| when.elapsed() >= Duration::from_millis(400))
        {
            let snapshot = match &self.source {
                Source::Dash => {
                    let (base, xml) = document(f).await?;
                    let mut clocks = state.clocks.clone();
                    let parsed = dash::parse(f, &base, &xml, &mut clocks)?;
                    state.clocks = clocks;
                    parsed
                }
                Source::Pair(audio) => pair(f, audio).await?,
            };
            state.snapshot = Some((Instant::now(), snapshot));
        }
        let doc = &state.snapshot.as_ref().ok_or(())?.1;
        let body = match part {
            "entry" => &doc.master,
            "video" => doc.video.as_ref().ok_or(())?,
            "audio" => doc.audio.as_ref().ok_or(())?,
            _ => return Err(()),
        };
        Response::builder()
            .header("content-type", "application/vnd.apple.mpegurl")
            .header("cache-control", "no-store")
            .body(Body::from(body.clone()))
            .map_err(|_| ())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn common_edge_does_not_guess_from_sequence_numbers() {
        let list = |start| {
            format!(
                "#EXTM3U\n#EXT-X-PROGRAM-DATE-TIME:2025-01-01T00:00:{start}Z\n#EXTINF:4,\nfirst.ts\n#EXTINF:4,\nsecond.ts\n"
            )
        };
        let (v, a) = align(&list("04.410"), &list("00.415")).unwrap();
        assert!(!v.contains("second.ts"));
        assert!(a.contains("second.ts"));
        assert!(align(&list("00.000"), &list("20.000")).is_err());
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "operator-supplied public manifests, no media requests"]
async fn live_manifest_smoke() {
    async fn bridge(name: &str) -> PeerHls {
        PeerHls::start_external(&std::env::var(name).unwrap(), None, false)
            .await
            .unwrap()
    }
    let mpd = bridge("FX_TEST_MPD").await.adaptive(None);
    let pair = bridge("FX_TEST_VIDEO")
        .await
        .adaptive(Some(bridge("FX_TEST_AUDIO").await));
    let master = bridge("FX_TEST_MASTER").await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(12))
        .build()
        .unwrap();
    for (name, source) in [("dash", mpd), ("pair", pair), ("master", master)] {
        let entry = client
            .get(&source.url)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        let urls: Vec<_> = entry
            .lines()
            .filter(|l| l.starts_with("http://"))
            .chain(
                entry
                    .lines()
                    .filter_map(|l| l.strip_prefix("#EXT-X-MEDIA:"))
                    .filter_map(|l| modern::attribute(l, "URI"))
                    .map(|s| s.trim_matches('"')),
            )
            .collect();
        assert!(urls.len() >= 2);
        for url in urls {
            assert!(url.starts_with(&source.fetcher.local));
            let media = client
                .get(url)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .text()
                .await
                .unwrap();
            let count = media.lines().filter(|l| l.starts_with("#EXTINF:")).count();
            assert!(count >= 2);
            assert!(
                media
                    .lines()
                    .filter(|l| !l.is_empty() && !l.starts_with('#'))
                    .all(|l| l.starts_with("http://127.0.0.1:"))
            );
            eprintln!(
                "{name} playlist: {count} segments, init map {}",
                media.contains("#EXT-X-MAP:")
            );
        }
    }
}
