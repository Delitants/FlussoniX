# DASH and HLS inputs

In **Media → Streams** or **Media → Templates**, choose **Source input**.

| Source | Input URL | Separate HLS audio URL |
| --- | --- | --- |
| MPEG-DASH | HTTP or HTTPS URL ending in `.mpd` | Leave blank |
| HLS master or combined stream | Master or media playlist ending in `.m3u8` | Leave blank |
| Separate HLS renditions | Video-only media playlist | Audio-only media playlist |

For an extensionless HLS URL use `hls://` for HTTP or `hlss://` for HTTPS. A query string after the filename is allowed. For DASH, use the MPD URL even when segments end in `.m4s`. The `m4s://` and `m4ss://` protocols are separate.

## Pairing audio with video

Choose playlists from the same broadcast with matching media timestamps and segment boundaries. FlussoniX uses program dates when available to find the latest common segment end within 100 ms. It keeps original media timestamps for synchronization. Without dates, playback relies on the source timestamps and corresponding live windows. Independent encoder clocks, different edits and drift correction are outside this mode.

The API stores both URLs on one input. Additional input rows remain failover choices.

```json
{
  "inputs": [
    {
      "url": "https://video.example/live/video.m3u8",
      "flussonix_hls_audio_url": "https://audio.example/live/audio.m3u8"
    },
    {"url": "https://backup.example/live/manifest.mpd"}
  ]
}
```

Use the same transport security for both URLs. Each configured origin has separate DNS pinning, credential handling and redirect checks. Supply [Basic credentials](http-basic.md) independently if required. Both playlists use the input's trusted CA setting. Nested media must stay on its own playlist's origin. Paired inputs and MPDs cannot use a native peer key.

## Supported formats

- DASH supports clear, single-period fragmented MP4 using `SegmentTemplate` with `SegmentTimeline` or fixed duration. It chooses the highest-bandwidth representation for each of video and audio. The parser bounds timeline expansion to 4,096 segments per track and uses the newest 12 for live playback. Multi-period transitions, DRM, SegmentBase, SegmentList and bandwidth switching are unsupported.
- The HLS reader accepts playlist versions 1 through 13. It handles variables, imports, query parameters, ordinary rendition groups, initialization maps, byte ranges, blocking reloads and delta updates with a matching prior window. It skips variants with unsupported required layouts. The version number alone does not guarantee codec or feature compatibility.
- For low-latency playlists with full segments the reader follows completed segments. If only parts are available at startup, the reader follows clear parts and suppresses the corresponding parent segments to avoid duplicates. Output uses the normal segment cadence. Encrypted part-only playback, content steering, interstitial playback and a subsecond latency guarantee are outside this profile.
- Copying AAC from MPEG-TS uses ADTS conversion on the fMP4 output when the audio probe identifies AAC. Verify both outputs with your source, especially for encrypted or byte-range input where the initial probe can be inconclusive.
