//! Normalize modern HLS playlists for the full-segment demuxer. Retain
//! rendition-specific state only for playlists that advertise delta updates.
use super::*;
use std::{collections::HashMap, sync::Mutex};
type Variables = HashMap<String, String>;
#[derive(Default)]
pub(super) struct State {
    exports: Mutex<Variables>,
    parts: Mutex<HashMap<Url, Parts>>,
    history: Mutex<HashMap<Url, String>>,
}
fn quoted(value: &str) -> Result<&str, ()> {
    value
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .ok_or(())
}
fn attributes(s: &str) -> Result<Vec<(&str, &str)>, ()> {
    let mut quote = false;
    let mut start = 0;
    let mut attrs = Vec::new();
    for (at, ch) in s.char_indices().chain(std::iter::once((s.len(), ','))) {
        match ch {
            '"' => quote = !quote,
            ',' if !quote => {
                let (k, v) = s[start..at].split_once('=').ok_or(())?;
                if attrs.len() >= 64 || attrs.iter().any(|(name, _)| *name == k) {
                    return Err(());
                }
                attrs.push((k, v));
                start = at + 1;
            }
            _ => {}
        }
    }
    if quote {
        return Err(());
    }
    Ok(attrs)
}
pub(super) fn attribute<'a>(s: &'a str, name: &str) -> Option<&'a str> {
    attributes(s)
        .ok()?
        .into_iter()
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v)
}
fn substitute(line: &str, vars: &Variables) -> Result<String, ()> {
    let mut rest = line;
    let mut out = String::new();
    while let Some((prefix, after)) = rest.split_once("{$") {
        let (name, tail) = after.split_once('}').ok_or(())?;
        out.push_str(prefix);
        out.push_str(vars.get(name).ok_or(())?);
        if out.len() > 64 * 1024 {
            return Err(());
        }
        rest = tail;
    }
    out.push_str(rest);
    Ok(out)
}
fn sequence(s: &str) -> Result<u64, ()> {
    s.lines()
        .find_map(|l| l.strip_prefix("#EXT-X-MEDIA-SEQUENCE:"))
        .map_or(Ok(0), |v| v.parse().map_err(|_| ()))
}
fn restore(old: &str, new: &str, skip: &str) -> Result<String, ()> {
    let count = attribute(skip, "SKIPPED-SEGMENTS")
        .ok_or(())?
        .parse::<u64>()
        .map_err(|_| ())?;
    let first = sequence(new)?.checked_sub(sequence(old)?).ok_or(())?;
    let end = first.checked_add(count).ok_or(())?;
    let mut index = 0;
    let mut missing = String::new();
    let mut key = None;
    let mut map = None;
    for line in old.lines() {
        if index == end {
            break;
        }
        if line.starts_with("#EXT-X-KEY:") {
            key = Some(line)
        }
        if line.starts_with("#EXT-X-MAP:") {
            map = Some(line)
        }
        if !line.starts_with('#') && !line.is_empty() {
            if index >= first {
                missing.push_str(line);
                missing.push('\n');
            }
            index += 1;
            if index == first {
                for tag in [key, map].into_iter().flatten() {
                    missing.push_str(tag);
                    missing.push('\n');
                }
            }
        } else if index >= first
            && (line == "#EXT-X-DISCONTINUITY"
                || [
                    "#EXTINF:",
                    "#EXT-X-KEY:",
                    "#EXT-X-MAP:",
                    "#EXT-X-PROGRAM-DATE-TIME:",
                    "#EXT-X-BYTERANGE:",
                    "#EXT-X-GAP",
                ]
                .iter()
                .any(|prefix| line.starts_with(prefix)))
        {
            missing.push_str(line);
            missing.push('\n');
        }
    }
    if index != end {
        return Err(());
    }
    Ok(new.replacen(&format!("#EXT-X-SKIP:{skip}\n"), &missing, 1))
}
fn identity(base: &Url) -> Url {
    let mut url = base.clone();
    let keep: Vec<_> = base
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|s| !s.starts_with("_HLS_") && !s.is_empty())
        .collect();
    url.set_query((!keep.is_empty()).then(|| keep.join("&")).as_deref());
    url
}
// Part-only startups cannot wait for the first parent to appear. Assign
// stable local sequence numbers to (parent MSN, part index) and stay in
// this mode until the worker generation ends. Completed parents are then
// omitted, including the parent of parts already sent to the decoder.
#[derive(Default)]
struct Parts {
    last: Option<((u64, u64), u64)>,
}
impl Parts {
    fn project(&mut self, s: &str) -> Result<String, ()> {
        let mut msn = sequence(s)?;
        let mut index = 0;
        let mut rows = Vec::new();
        let mut prefix = String::new();
        let mut target = 1;
        let mut previous_range = None;
        for l in s.lines() {
            if let Some(attrs) = l.strip_prefix("#EXT-X-PART:") {
                let value = |name| attribute(attrs, name).ok_or(());
                let duration = value("DURATION")?.parse::<f64>().map_err(|_| ())?;
                if !(0.001..=30.).contains(&duration) || rows.len() >= 4096 {
                    return Err(());
                }
                target = target.max(duration.ceil() as u64);
                let uri = quoted(value("URI")?)?;
                if uri.is_empty() || uri.starts_with('#') || uri.trim() != uri || uri.len() > 8192 {
                    return Err(());
                }
                let mut row = std::mem::take(&mut prefix);
                if attribute(attrs, "GAP") == Some("YES") {
                    row.push_str("#EXT-X-GAP\n");
                }
                row.push_str(&format!("#EXTINF:{duration},\n"));
                if let Some(range) = attribute(attrs, "BYTERANGE") {
                    let range = quoted(range)?;
                    let (size, offset) = match range.split_once('@') {
                        Some((size, start)) => (size, start.parse::<u64>().map_err(|_| ())?),
                        None => (
                            range,
                            previous_range.filter(|(last, _)| *last == uri).ok_or(())?.1,
                        ),
                    };
                    let size = size.parse::<u64>().map_err(|_| ())?;
                    if size == 0 {
                        return Err(());
                    }
                    previous_range = Some((uri, offset.checked_add(size).ok_or(())?));
                    row.push_str(&format!("#EXT-X-BYTERANGE:{size}@{offset}\n"));
                } else {
                    previous_range = None
                }
                row.push_str(uri);
                row.push('\n');
                rows.push(((msn, index), row));
                index += 1;
            } else if !l.is_empty() && !l.starts_with('#') {
                msn = msn.checked_add(1).ok_or(())?;
                index = 0;
            } else if l.starts_with("#EXT-X-KEY:") && !l.starts_with("#EXT-X-KEY:METHOD=NONE") {
                // Changing the sequence would change an implicit cipher IV.
                return Err(());
            } else if l == "#EXT-X-DISCONTINUITY"
                || l.starts_with("#EXT-X-PROGRAM-DATE-TIME:")
                || l.starts_with("#EXT-X-MAP:")
            {
                prefix.push_str(l);
                prefix.push('\n');
            }
        }
        let first = rows.first().ok_or(())?.0;
        let start = if let Some((prev, seq)) = self.last {
            if let Some(i) = rows.iter().position(|(id, _)| *id == prev) {
                seq.checked_sub(i as u64).ok_or(())?
            } else if prev < first {
                seq.checked_add(1).ok_or(())?
            } else {
                return Err(());
            }
        } else {
            0
        };
        let mut out = format!(
            "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{target}\n#EXT-X-MEDIA-SEQUENCE:{start}\n"
        );
        for (_, row) in &rows {
            out.push_str(row)
        }
        if s.lines().any(|l| l == "#EXT-X-ENDLIST") {
            out.push_str("#EXT-X-ENDLIST\n")
        }
        self.last = Some((
            rows.last().ok_or(())?.0,
            start.checked_add(rows.len() as u64 - 1).ok_or(())?,
        ));
        Ok(out)
    }
}
impl State {
    // Request the next completed media segment. The downstream segment
    // muxer uses full segments, so never expose both a part and its parent.
    pub fn reload(&self, base: &Url) -> Option<Url> {
        if base.query_pairs().any(|(key, _)| key.starts_with("_HLS_")) {
            return None;
        }
        let cache = self.history.lock().ok()?;
        let prev = cache.get(base)?;
        if prev.contains("#EXT-X-ENDLIST") {
            return None;
        }
        let control = prev
            .lines()
            .find_map(|l| l.strip_prefix("#EXT-X-SERVER-CONTROL:"))?;
        let mut url = base.clone();
        if attribute(control, "CAN-BLOCK-RELOAD") == Some("YES") {
            let count = prev.lines().filter(|l| l.starts_with("#EXTINF:")).count();
            let msn = sequence(prev).ok()?.checked_add(count as u64)?;
            url.query_pairs_mut()
                .append_pair("_HLS_msn", &msn.to_string());
            if self.parts.lock().ok()?.contains_key(base) {
                let part = prev
                    .lines()
                    .rev()
                    .take_while(|l| l.starts_with('#') || l.is_empty())
                    .filter(|l| l.starts_with("#EXT-X-PART:"))
                    .count();
                url.query_pairs_mut()
                    .append_pair("_HLS_part", &part.to_string());
            }
        }
        if attribute(control, "CAN-SKIP-UNTIL").is_some() {
            url.query_pairs_mut().append_pair("_HLS_skip", "YES");
        }
        (url != *base).then_some(url)
    }
    fn define(&self, vars: &mut Variables, base: &Url, s: &str) -> Result<(), ()> {
        let attrs = attributes(s)?;
        let get = |name: &str| {
            attrs
                .iter()
                .find(|(k, _)| *k == name)
                .and_then(|(_, v)| quoted(v).ok())
        };
        let (name, value) = match (get("NAME"), get("VALUE"), get("IMPORT"), get("QUERYPARAM")) {
            (Some(n), Some(v), None, None) => (n, v.to_owned()),
            (None, None, Some(n), None) => (
                n,
                self.exports
                    .lock()
                    .map_err(|_| ())?
                    .get(n)
                    .ok_or(())?
                    .clone(),
            ),
            (None, None, None, Some(n)) => {
                let value = base
                    .query()
                    .ok_or(())?
                    .split('&')
                    .filter_map(|p| p.split_once('='))
                    .find(|(k, _)| *k == n)
                    .ok_or(())?
                    .1;
                (n, value.to_owned())
            }
            _ => return Err(()),
        };
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            || value.len() > 4096
            || value.contains(['"', '\r', '\n'])
            || value.contains("{$")
            || vars.len() >= 64
            || vars.insert(name.into(), value).is_some()
        {
            return Err(());
        }
        Ok(())
    }
    pub fn normalize(&self, base: &Url, s: &str) -> Result<String, ()> {
        let mut vars = Variables::new();
        let mut out = String::new();
        let mut master = false;
        let mut version = None;
        let mut discard_variant = false;
        for raw in s.lines() {
            if let Some(v) = raw.strip_prefix("#EXT-X-VERSION:") {
                if version.replace(v).is_some() || !matches!(v.parse::<u32>(), Ok(1..=13)) {
                    return Err(());
                }
            }
            if let Some(attrs) = raw.strip_prefix("#EXT-X-DEFINE:") {
                self.define(&mut vars, base, attrs)?;
                continue;
            }
            if discard_variant && !raw.starts_with('#') && !raw.is_empty() {
                discard_variant = false;
                continue;
            }
            // Steering and interstitials are playback instructions. The worker
            // stays on the configured pathway and ingests primary media only.
            if raw.starts_with("#EXT-X-CONTENT-STEERING:") || raw.starts_with("#EXT-X-DATERANGE:") {
                continue;
            }
            let line = substitute(raw, &vars)?;
            if let Some(attrs) = line.strip_prefix("#EXT-X-STREAM-INF:") {
                master = true;
                if attributes(attrs)?.iter().any(|(k, v)| {
                    k.starts_with("REQ-")
                        && !(*k == "REQ-VIDEO-LAYOUT"
                            && quoted(v)
                                .is_ok_and(|layouts| layouts.split(',').any(|l| l == "CH-MONO")))
                }) {
                    discard_variant = true;
                    continue;
                }
            }
            out.push_str(&line);
            out.push('\n');
            if out.len() > 1024 * 1024 {
                return Err(());
            }
        }
        if master {
            if !out.lines().any(|l| l.starts_with("#EXT-X-STREAM-INF:")) {
                return Err(());
            }
            *self.exports.lock().map_err(|_| ())? = vars;
        }
        let skip = out.lines().find_map(|l| l.strip_prefix("#EXT-X-SKIP:"));
        if skip.is_some() || out.contains("CAN-SKIP-UNTIL=") || out.contains("CAN-BLOCK-RELOAD=YES")
        {
            let identity = identity(base);
            let mut history = self.history.lock().map_err(|_| ())?;
            if let Some(skip) = skip {
                out = restore(history.get(&identity).ok_or(())?, &out, skip)?;
                if out.len() > 1024 * 1024 || out.contains("#EXT-X-SKIP:") {
                    return Err(());
                }
            }
            if history.len() >= 16 && !history.contains_key(&identity) {
                history.clear()
            }
            if history.values().map(String::len).sum::<usize>() + out.len() > 4 * 1024 * 1024 {
                history.clear()
            }
            history.insert(identity, out.clone());
        }
        if !master && out.contains("#EXT-X-PART:") {
            let mut parts = self.parts.lock().map_err(|_| ())?;
            let key = identity(base);
            if !out.contains("#EXTINF:") && !parts.contains_key(&key) {
                if parts.len() >= 16 {
                    return Err(());
                }
                parts.insert(key.clone(), Parts::default());
            }
            if let Some(window) = parts.get_mut(&key) {
                return window.project(&out);
            }
        } else if !master
            && self
                .parts
                .lock()
                .map_err(|_| ())?
                .contains_key(&identity(base))
        {
            return Err(());
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn part_only_start_does_not_replay_the_parent() {
        let state = State::default();
        let u = Url::parse("https://example.org/parts.m3u8").unwrap();
        let head = "#EXTM3U\n#EXT-X-VERSION:10\n#EXT-X-MEDIA-SEQUENCE:25\n#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES\n#EXT-X-MAP:URI=\"init.mp4\"\n";
        let part = "#EXT-X-PART:URI=\"25.m4s\",DURATION=0.4,BYTERANGE=\"100@0\",INDEPENDENT=YES\n#EXT-X-PART:URI=\"25.m4s\",DURATION=0.4,BYTERANGE=\"200\"\n";
        let visible = state.normalize(&u, &format!("{head}{part}")).unwrap();
        assert!(visible.contains("#EXT-X-BYTERANGE:200@100"));
        assert_eq!(
            state.reload(&u).unwrap().query(),
            Some("_HLS_msn=25&_HLS_part=2")
        );
        let next = "#EXT-X-PART:URI=\"26.m4s\",DURATION=0.4,INDEPENDENT=YES\n";
        let visible = state
            .normalize(&u, &format!("{head}{part}#EXTINF:0.8,\nparent.m4s\n{next}"))
            .unwrap();
        assert_eq!(visible.matches("#EXTINF:").count(), 3);
        assert!(!visible.contains("parent.m4s"));
        let slid = state
            .normalize(&u, &format!("{}{next}", head.replace(":25", ":26")))
            .unwrap();
        assert!(slid.contains("SEQUENCE:2\n"));
    }
    #[test]
    fn recent_versions_and_ll_hls_reload() {
        let u = Url::parse("https://example.org/video.m3u8?session=a%2Fb").unwrap();
        for version in 1..=13 {
            let state = State::default();
            let playlist = format!(
                "#EXTM3U\n#EXT-X-VERSION:{version}\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\nv.ts\n"
            );
            assert_eq!(state.normalize(&u, &playlist).unwrap(), playlist);
            assert!(state.reload(&u).is_none());
        }
        let state = State::default();
        let ll = "#EXTM3U\n#EXT-X-VERSION:10\n#EXT-X-MEDIA-SEQUENCE:100\n#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,CAN-SKIP-UNTIL=24\n#EXT-X-PART-INF:PART-TARGET=0.5\n#EXTINF:4,\nv.ts\n#EXT-X-PART:URI=\"v1.mp4\",DURATION=0.5\n#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"v2.mp4\"\n";
        state.normalize(&u, ll).unwrap();
        let next = state.reload(&u).unwrap();
        assert_eq!(
            next.query(),
            Some("session=a%2Fb&_HLS_msn=101&_HLS_skip=YES")
        );
        assert_eq!(identity(&next), u);
        assert!(state.reload(&next).is_none());
        let delta = "#EXTM3U\n#EXT-X-VERSION:10\n#EXT-X-MEDIA-SEQUENCE:100\n#EXT-X-SKIP:SKIPPED-SEGMENTS=1\n#EXTINF:4,\nv1.ts\n";
        let merged = state.normalize(&next, delta).unwrap();
        assert!(merged.contains("v.ts\n#EXTINF:4,\nv1.ts"));
        assert!(!merged.contains("v1.mp4"));
    }
    #[test]
    fn variables_and_required_layouts() {
        let state = State::default();
        let u = Url::parse("https://example.org/m.m3u8?auth=a%2Fb").unwrap();
        let master=state.normalize(&u,"#EXTM3U\n#EXT-X-VERSION:13\n#EXT-X-DEFINE:QUERYPARAM=\"auth\"\n#EXT-X-STREAM-INF:BANDWIDTH=123,REQ-VIDEO-LAYOUT=\"CH-STEREO\"\nbad.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=124,REQ-VIDEO-LAYOUT=\"CH-MONO\"\nvideo.m3u8").unwrap();
        assert!(!master.contains("bad.m3u8"));
        let media=state.normalize(&u,"#EXTM3U\n#EXT-X-DEFINE:IMPORT=\"auth\"\n#EXT-X-DEFINE:NAME=\"p\",VALUE=\"seg\"\n{$p}.ts?a={$auth}").unwrap();
        assert_eq!(media, "#EXTM3U\nseg.ts?a=a%2Fb\n");
        assert!(state.normalize(&u, "#EXTM3U\n{$undefined}").is_err());
    }
    #[test]
    fn delta_requires_a_matching_window() {
        let state = State::default();
        let u = Url::parse("https://example.org/v.m3u8").unwrap();
        let delta =
            "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:9\n#EXT-X-SKIP:SKIPPED-SEGMENTS=1\n#EXTINF:4,\n10.ts\n";
        assert!(state.normalize(&u, delta).is_err());
        state.normalize(&u,"#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:8\n#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL=24\n#EXTINF:4,\n8.ts\n#EXTINF:4,\n9.ts\n").unwrap();
        let merged = state.normalize(&u, delta).unwrap();
        assert!(merged.contains("#EXTINF:4,\n9.ts\n#EXTINF:4,\n10.ts"));
        assert!(!merged.contains("8.ts"));
    }
}
