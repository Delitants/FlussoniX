//! Project a clear ISO-BMFF MPD onto the local HLS reader. No XML, template
//! strings or upstream URLs reach the decoder. A live timeline can slide even
//! when the packager omits startNumber (notably $Time$ manifests).
use super::*;
use roxmltree::Node;
use std::fmt::Write;

const LIMIT: usize = 4096;
type Element<'a> = Node<'a, 'a>;
#[derive(Clone, Default)]
pub(super) struct Clock {
    last: Option<(u64, u64)>,
}
impl Clock {
    fn sequence(&mut self, segments: &[(u64, u64)], first: u64) -> Result<u64, ()> {
        let sequence = match self.last {
            Some((t, seq)) => {
                if let Some(i) = segments.iter().position(|s| s.0 == t) {
                    seq.checked_sub(i as u64).ok_or(())?
                } else if segments[0].0 > t {
                    seq.checked_add(1).ok_or(())?
                } else {
                    return Err(());
                }
            }
            None => first,
        };
        self.last = Some((
            segments.last().ok_or(())?.0,
            sequence.checked_add(segments.len() as u64 - 1).ok_or(())?,
        ));
        Ok(sequence)
    }
}

fn child<'a>(n: Element<'a>, name: &str) -> Option<Element<'a>> {
    n.children().find(|x| x.has_tag_name(name))
}
fn number(n: Element<'_>, key: &str, default: u64) -> Result<u64, ()> {
    n.attribute(key)
        .map_or(Ok(default), |v| v.parse().map_err(|_| ()))
}
fn duration(value: &str) -> Result<f64, ()> {
    let mut rest = value.strip_prefix("PT").ok_or(())?;
    let mut secs = 0.;
    for (unit, mult) in [('H', 3600.), ('M', 60.), ('S', 1.)] {
        if let Some((v, tail)) = rest.split_once(unit) {
            secs += v.parse::<f64>().map_err(|_| ())? * mult;
            rest = tail;
        }
    }
    if !rest.is_empty() || !secs.is_finite() || secs <= 0. {
        return Err(());
    }
    Ok(secs)
}
fn expand(template: &str, rep: Element<'_>, time: u64, seq: u64) -> Result<String, ()> {
    let mut out = String::new();
    let mut rest = template;
    while let Some((head, tail)) = rest.split_once('$') {
        out.push_str(head);
        let (field, after) = tail.split_once('$').ok_or(())?;
        rest = after;
        match field {
            "" => out.push('$'),
            "RepresentationID" => out.push_str(rep.attribute("id").ok_or(())?),
            _ => {
                let (name, width) = if let Some((key, format)) = field.split_once("%0") {
                    let width = format
                        .strip_suffix('d')
                        .ok_or(())?
                        .parse::<usize>()
                        .map_err(|_| ())?;
                    if width > 20 {
                        return Err(());
                    }
                    (key, width)
                } else {
                    (field, 0)
                };
                let value = match name {
                    "Bandwidth" => number(rep, "bandwidth", 0)?,
                    "Time" => time,
                    "Number" => seq,
                    _ => return Err(()),
                };
                write!(out, "{value:0width$}").map_err(|_| ())?;
            }
        }
        if out.len() > 4096 {
            return Err(());
        }
    }
    out.push_str(rest);
    if out.len() > 4096 {
        return Err(());
    }
    Ok(out)
}
struct Track {
    audio: bool,
    bandwidth: u64,
    playlist: Bytes,
}

fn track(
    f: &Fetcher,
    base: &Url,
    rep: Element<'_>,
    live: bool,
    clock: &mut Clock,
) -> Result<Track, ()> {
    let set = rep.parent_element().ok_or(())?;
    let period = set.parent_element().ok_or(())?;
    let root = period.parent_element().ok_or(())?;
    let mut origin = base.clone();
    for node in [root, period, set, rep] {
        if let Some(b) = child(node, "BaseURL") {
            origin = origin.join(b.text().ok_or(())?.trim()).map_err(|_| ())?;
            if !permitted(&f.origin, &origin) {
                return Err(());
            }
        }
    }
    let template = [rep, set, period]
        .into_iter()
        .find_map(|n| child(n, "SegmentTemplate"))
        .ok_or(())?;
    let scale = number(template, "timescale", 1)?;
    if scale == 0 {
        return Err(());
    }
    let first = number(template, "startNumber", 1)?;
    let length = period
        .attribute("duration")
        .or(root.attribute("mediaPresentationDuration"));
    let end =
        || -> Result<u64, ()> { Ok((duration(length.ok_or(())?)? * scale as f64).ceil() as u64) };
    let mut segments = Vec::new();
    if let Some(timeline) = child(template, "SegmentTimeline") {
        let mut t = 0;
        let mut rows = timeline
            .children()
            .filter(|s| s.has_tag_name("S"))
            .peekable();
        while let Some(row) = rows.next() {
            t = number(row, "t", t)?;
            let d = number(row, "d", 0)?;
            if d == 0 {
                return Err(());
            }
            let count = if row.attribute("r") == Some("-1") {
                let next = match rows.peek() {
                    Some(n) => number(*n, "t", 0)?,
                    None => end()?,
                };
                next.checked_sub(t).ok_or(())?.div_ceil(d)
            } else {
                number(row, "r", 0)?.checked_add(1).ok_or(())?
            };
            if count > (LIMIT - segments.len()) as u64 {
                return Err(());
            }
            for _ in 0..count {
                if segments.last().is_some_and(|&(prev, _)| prev >= t) {
                    return Err(());
                }
                segments.push((t, d));
                t = t.checked_add(d).ok_or(())?;
            }
        }
    } else {
        let d = number(template, "duration", 0)?;
        if d == 0 {
            return Err(());
        }
        let (start, count) = if live {
            let epoch = chrono::DateTime::parse_from_rfc3339(
                root.attribute("availabilityStartTime").ok_or(())?,
            )
            .map_err(|_| ())?;
            let elapsed = (chrono::Utc::now() - epoch.to_utc()).num_milliseconds() as f64 / 1000.0;
            let offset = match period.attribute("start") {
                None | Some("PT0S") => 0.,
                Some(v) => duration(v)?,
            };
            let complete = ((elapsed - offset) * scale as f64 / d as f64) as u64;
            let window = match root.attribute("timeShiftBufferDepth") {
                Some(v) => (duration(v)? * scale as f64 / d as f64) as u64,
                None => 8,
            };
            (complete.saturating_sub(window.min(8)), complete)
        } else {
            (0, end()?.div_ceil(d))
        };
        if count - start > LIMIT as u64 {
            return Err(());
        }
        for i in start..count {
            segments.push((i.checked_mul(d).ok_or(())?, d));
        }
    }
    let max = segments
        .iter()
        .map(|s| s.1)
        .max()
        .ok_or(())?
        .div_ceil(scale);
    if max > 3600 {
        return Err(());
    }
    let skip = if live {
        segments.len().saturating_sub(12)
    } else {
        0
    };
    let start = if child(template, "SegmentTimeline").is_none() {
        segments[skip].0 / segments[skip].1
    } else {
        skip as u64
    };
    let segments = &segments[skip..];
    let start = first.checked_add(start).ok_or(())?;
    let seq = if live {
        clock.sequence(segments, start)?
    } else {
        start
    };
    let uri = |key, time, index| {
        local_uri(
            f,
            &origin,
            &expand(template.attribute(key).ok_or(())?, rep, time, index)?,
        )
    };
    let init = uri("initialization", segments[0].0, start)?;
    let mut out = format!(
        "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{max}\n#EXT-X-MEDIA-SEQUENCE:{seq}\n#EXT-X-MAP:URI=\"{init}\"\n"
    );
    for (i, &(t, d)) in segments.iter().enumerate() {
        let media = uri("media", t, start.checked_add(i as u64).ok_or(())?)?;
        writeln!(out, "#EXTINF:{:.9},\n{media}", d as f64 / scale as f64).map_err(|_| ())?;
        if out.len() > 4 * 1024 * 1024 {
            return Err(());
        }
    }
    if !live {
        out.push_str("#EXT-X-ENDLIST\n");
    }
    Ok(Track {
        audio: kind(rep) == Some("audio"),
        bandwidth: number(rep, "bandwidth", 1)?,
        playlist: out.into(),
    })
}
fn kind<'a>(rep: Element<'a>) -> Option<&'a str> {
    [rep, rep.parent_element()?]
        .into_iter()
        .find_map(|n| n.attribute("contentType").or(n.attribute("mimeType")))
        .map(|s| s.split('/').next().unwrap())
}
pub(super) struct Snapshot {
    pub master: Bytes,
    pub video: Option<Bytes>,
    pub audio: Option<Bytes>,
}
pub(super) fn parse(
    f: &Fetcher,
    base: &Url,
    xml: &[u8],
    clocks: &mut [Clock; 2],
) -> Result<Snapshot, ()> {
    let text = std::str::from_utf8(xml).map_err(|_| ())?;
    let doc = roxmltree::Document::parse_with_options(
        text,
        roxmltree::ParsingOptions {
            allow_dtd: false,
            nodes_limit: 20000,
        },
    )
    .map_err(|_| ())?;
    let root = doc.root_element();
    if !root.has_tag_name("MPD")
        || root.children().filter(|n| n.has_tag_name("Period")).count() != 1
        || root.descendants().any(|n| {
            n.has_tag_name("ContentProtection") || n.attributes().any(|a| a.name() == "href")
        })
    {
        return Err(());
    }
    let live = root.attribute("type") == Some("dynamic");
    let period = child(root, "Period").ok_or(())?;
    let mut audio = None;
    let mut video = None;
    let mut bandwidth = 0u64;
    for (i, name) in ["video", "audio"].iter().enumerate() {
        let best = period
            .children()
            .filter(|n| n.has_tag_name("AdaptationSet"))
            .flat_map(|n| n.children())
            .filter(|n| n.has_tag_name("Representation") && kind(*n) == Some(*name))
            .max_by_key(|n| number(*n, "bandwidth", 0).unwrap_or(0));
        if let Some(rep) = best {
            let tr = track(f, base, rep, live, &mut clocks[i])?;
            bandwidth = bandwidth.saturating_add(tr.bandwidth);
            if tr.audio {
                audio = Some(tr.playlist)
            } else {
                video = Some(tr.playlist)
            }
        }
    }
    let local = |s: &str| format!("{}{s}/resource.m3u8", f.local);
    let mut master = String::from("#EXTM3U\n#EXT-X-VERSION:7\n");
    let group = if audio.is_some() && video.is_some() {
        writeln!(master,"#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"default\",DEFAULT=YES,AUTOSELECT=YES,URI=\"{}\"",local("audio")).map_err(|_|())?;
        ",AUDIO=\"a\""
    } else {
        ""
    };
    let main = if video.is_some() {
        "video"
    } else if audio.is_some() {
        "audio"
    } else {
        return Err(());
    };
    writeln!(
        master,
        "#EXT-X-STREAM-INF:BANDWIDTH={bandwidth}{group}\n{}",
        local(main)
    )
    .map_err(|_| ())?;
    Ok(Snapshot {
        master: master.into(),
        video,
        audio,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn sliding_timeline_emits_stable_sequence_and_sealed_urls() {
        let source = PeerHls::start_external("https://127.0.0.1/path/test.mpd", None, false)
            .await
            .unwrap();
        let f = &source.fetcher;
        let mut clocks = Default::default();
        let xml = r#"<MPD type="dynamic"><Period><AdaptationSet mimeType="video/mp4"><BaseURL>media/</BaseURL><SegmentTemplate timescale="90000" initialization="$RepresentationID$_init.mp4" media="$RepresentationID$_t$Time$_$Number%05d$.m4s"><SegmentTimeline><S t="90000000000" d="360000" r="7"/></SegmentTimeline></SegmentTemplate><Representation id="hd" bandwidth="500"/><Representation id="low" bandwidth="100"/></AdaptationSet></Period></MPD>"#;
        let mut read = |body: &str| {
            parse(f, &f.origin, body.as_bytes(), &mut clocks)
                .map(|s| String::from_utf8(s.video.unwrap().to_vec()).unwrap())
        };
        let first = read(xml).unwrap();
        assert!(first.contains("SEQUENCE:1\n"));
        assert!(!first.contains("hd_"));
        let local = first.lines().find(|l| l.starts_with("http://")).unwrap();
        let token = local
            .strip_prefix(&f.local)
            .unwrap()
            .split('/')
            .next()
            .unwrap();
        assert_eq!(
            f.tokens.open(token).unwrap().path(),
            "/path/media/hd_t90000000000_00001.m4s"
        );
        let next = read(&xml.replace("90000000000", "90000360000")).unwrap();
        assert!(next.contains("SEQUENCE:2\n"));
        for bad in [
            xml.replace("media/", "https://other.invalid/"),
            xml.replace("media/", "file:///"),
            xml.replace("r=\"7\"", "r=\"99999999999\""),
            xml.replace("<Period>", "<Period><ContentProtection/>"),
            xml.replace("360000", "0"),
            xml.replace("$Time$", "$Unknown$"),
            xml.replace("media/", "http://127.0.0.1/"),
        ] {
            assert!(read(&bad).is_err());
        }
    }
}
