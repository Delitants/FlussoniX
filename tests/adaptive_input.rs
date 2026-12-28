//! Advancing, owned playlists. No public source or codec fixture is needed.
use axum::{Router, extract::Path, http::StatusCode, routing::get};
use flussonix::{config::ConfigStore, media::Engine};
use serde_json::json;
use std::{
    path::Path as FsPath,
    time::{Duration, Instant},
};
use tokio::process::Command;

#[test]
fn paired_inputs_save_as_one_failover_choice() {
    let dir = tempfile::tempdir().unwrap();
    let store = ConfigStore::open(dir.path().join("cfg")).unwrap();
    let pair = json!({"url":"https://video.example/live.m3u8","flussonix_hls_audio_url":"hlss://audio.example/list"});
    store
        .put(
            "templates",
            "owned",
            json!({"inputs":[pair,{"url":"https://backup.example/live.mpd?x=1"}]}),
        )
        .unwrap();
    store
        .put("streams", "owned", json!({"template":"owned"}))
        .unwrap();
    assert_eq!(store.effective("owned").unwrap()["inputs"][0], pair);
    for invalid in [
        "http://example.org/media.m3u8",
        "file:///tmp/input.m3u8",
        "https://video.example/live.m3u8",
        "https://example.org/live.mpd",
        "hlss://example.org/live#f",
    ] {
        assert!(
            store
                .put(
                    "streams",
                    "bad",
                    json!({"inputs":[{"url":pair["url"],"flussonix_hls_audio_url":invalid}]})
                )
                .is_err()
        );
    }
    assert!(
        store
            .put(
                "streams",
                "bad",
                json!({"template":"owned","flussonix_peer_key":"owned-peer-secret"})
            )
            .is_err()
    );
}

async fn generate(dir: &FsPath) {
    for (media, extra) in [
        (
            "testsrc2=size=160x90:rate=25",
            vec![
                "-c:v",
                "libx264",
                "-threads",
                "1",
                "-preset",
                "ultrafast",
                "-g",
                "25",
                "-f",
                "hls",
                "-hls_time",
                "1",
                "-hls_list_size",
                "0",
                "v.m3u8",
            ],
        ),
        (
            "sine=sample_rate=48000",
            vec![
                "-c:a",
                "aac",
                "-f",
                "hls",
                "-hls_time",
                "1",
                "-hls_list_size",
                "0",
                "a.m3u8",
            ],
        ),
        (
            "testsrc2=size=160x90:rate=25",
            vec![
                "-f",
                "lavfi",
                "-i",
                "sine=sample_rate=48000",
                "-t",
                "32",
                "-c:v",
                "libx264",
                "-threads",
                "1",
                "-preset",
                "ultrafast",
                "-g",
                "25",
                "-c:a",
                "aac",
                "-f",
                "dash",
                "-seg_duration",
                "1",
                "-use_template",
                "1",
                "-use_timeline",
                "1",
                "live.mpd",
            ],
        ),
    ] {
        let status = tokio::time::timeout(
            Duration::from_secs(20),
            Command::new("ffmpeg")
                .current_dir(dir)
                .kill_on_drop(true)
                .args(["-v", "error", "-f", "lavfi", "-t", "32", "-i", media])
                .args(extra)
                .status(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(status.success());
    }
}
fn mpd(first: usize) -> String {
    let mut xml = String::from("<MPD type=\"dynamic\"><Period>");
    for (id, kind, scale) in [(0, "video", 12800), (1, "audio", 48000)] {
        xml += &format!(
            r#"<AdaptationSet mimeType="{kind}/mp4"><SegmentTemplate timescale="{scale}" initialization="init-stream$RepresentationID$.m4s" media="chunk-stream$RepresentationID$-$Number%05d$.m4s" startNumber="{}"><SegmentTimeline><S t="{}" d="{scale}" r="5"/></SegmentTimeline></SegmentTemplate><Representation id="{id}" bandwidth="100000"/></AdaptationSet>"#,
            first + 1,
            first * scale
        );
    }
    xml + "</Period></MPD>"
}
fn hls(track: &str, first: usize) -> String {
    let mut list = format!(
        "#EXTM3U\n#EXT-X-VERSION:13\n#EXT-X-DEFINE:NAME=\"track\",VALUE=\"{track}\"\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:{first}\n#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,CAN-SKIP-UNTIL=6\n#EXT-X-PART-INF:PART-TARGET=0.5\n"
    );
    for i in first..first + 6 {
        list += &format!(
            "#EXT-X-PROGRAM-DATE-TIME:2026-01-01T00:00:{i:02}.000Z\n#EXTINF:1,\n{{$track}}{i}.ts\n"
        );
    }
    list + "#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"next.ts\"\n"
}
async fn verify(file: &FsPath) {
    let probe = Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-show_entries",
            "stream=codec_name,start_time",
            "-of",
            "json",
        ])
        .arg(file)
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&probe.stdout).unwrap();
    let tracks = json["streams"].as_array().unwrap();
    let start = |codec: &str| {
        tracks.iter().find(|s| s["codec_name"] == codec).unwrap()["start_time"]
            .as_str()
            .unwrap()
            .parse::<f64>()
            .unwrap()
    };
    let drift = (start("h264") - start("aac")).abs();
    eprintln!(
        "{} start difference {:.1} ms",
        file.file_name().unwrap().to_string_lossy(),
        drift * 1000.
    );
    assert!(drift < 0.06, "{tracks:?}");
    let result = Command::new("ffmpeg")
        .args(["-v", "error", "-xerror", "-threads", "1", "-i"])
        .arg(file)
        .args(["-map", "0:v", "-map", "0:a", "-f", "null", "-"])
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
#[tokio::test]
async fn live_dash_and_paired_hls_deliver_synced_ts_and_fmp4() {
    let dir = tempfile::tempdir().unwrap();
    generate(dir.path()).await;
    let root = dir.path().to_owned();
    let started = Instant::now();
    let router = Router::new().route(
        "/{file}",
        get(move |Path(file): Path<String>| {
            let root = root.clone();
            async move {
                let first = started.elapsed().as_secs().min(20) as usize;
                match file.as_str() {
                    "input.mpd" => Ok(mpd(first).into_bytes()),
                    "video.m3u8" => Ok(hls("v", first + 1).into_bytes()),
                    "audio.m3u8" => Ok(hls("a", first).into_bytes()),
                    _ if file
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-.".contains(&c)) =>
                    {
                        tokio::fs::read(root.join(file))
                            .await
                            .map_err(|_| StatusCode::NOT_FOUND)
                    }
                    _ => Err(StatusCode::NOT_FOUND),
                }
            }
        }),
    );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(socket, router).await.unwrap()
    }));
    let engine = Engine::new(dir.path().join("media"), "ffmpeg");
    for (name, row) in [
        (
            "pair",
            json!({"url":format!("{base}/video.m3u8"),"flussonix_hls_audio_url":format!("{base}/audio.m3u8")}),
        ),
        (
            "dash",
            json!({"url":format!("{base}/input.mpd?token=owned")}),
        ),
    ] {
        engine.ensure(name, &json!({"inputs":[row]})).await.unwrap();
    }
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        for name in ["pair", "dash"] {
            for prefix in ["", "fmp4/"] {
                loop {
                    if let Ok(list) = engine.read(name, &format!("{prefix}index.m3u8")).await {
                        let text = String::from_utf8(list.to_vec()).unwrap();
                        let files: Vec<_> = text
                            .lines()
                            .filter(|s| !s.starts_with('#') && !s.is_empty())
                            .collect();
                        if files.len() >= 2 {
                            let mut init = Vec::new();
                            if !prefix.is_empty() {
                                let file = text
                                    .split("URI=\"")
                                    .nth(1)
                                    .unwrap()
                                    .split('"')
                                    .next()
                                    .unwrap();
                                init.extend(
                                    engine.read(name, &format!("{prefix}{file}")).await.unwrap(),
                                );
                            }
                            for file in files.iter().take(2) {
                                let mut data = init.clone();
                                data.extend(
                                    engine.read(name, &format!("{prefix}{file}")).await.unwrap(),
                                );
                                let path = dir.path().join(format!("{name}-{file}"));
                                tokio::fs::write(&path, data).await.unwrap();
                                verify(&path).await;
                            }
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    })
    .await;
    let stats = (engine.stats("pair").await, engine.stats("dash").await);
    engine.stop_all().await;
    drop(server);
    assert!(result.is_ok(), "{stats:?}");
}
