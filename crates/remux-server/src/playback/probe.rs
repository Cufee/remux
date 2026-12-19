use crate::{
    ResultExt, api,
    common::{HideConsole, TickUnit, ToRunTimeTicks},
    conversions::apply_filename_guess,
    db,
    device_profile::{AudioCodec, SubtitleCodec, VideoCodec},
};
use anyhow::{Result, anyhow};
use isolang::Language;
use remux_sdks::remux::{MediaSegmentType, MediaSegments, Segment};
use serde::Deserialize;
use std::{
    collections::{HashMap, VecDeque},
    str::FromStr,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

fn should_retry_with_relaxed_hls_extensions(stderr: &str) -> bool {
    stderr.contains("allowed_segment_extensions")
        || stderr.contains("mismatches allowed extensions")
}

fn ffprobe_args(
    url: &str,
    allow_nonstandard_hls_extensions: bool,
    headers: Option<&str>,
) -> Vec<String> {
    let mut args = vec![
        "-v".into(),
        "error".into(),
        "-print_format".into(),
        "json".into(),
        "-show_chapters".into(),
        "-show_streams".into(),
        "-show_format".into(),
    ];
    if allow_nonstandard_hls_extensions {
        args.extend([
            "-allowed_extensions".into(),
            "ALL".into(),
            "-allowed_segment_extensions".into(),
            "ALL".into(),
            "-extension_picky".into(),
            "0".into(),
        ]);
    }
    if let Some(headers) = headers {
        args.extend(["-headers".into(), headers.into()]);
    }
    args.push(url.into());
    args
}

#[cfg(test)]
mod extension_retry_tests {
    #[test]
    fn retries_hls_probe_when_extension_validation_rejects_a_proxy_segment() {
        let stderr =
            "[hls] URL https://relay.example/hls is not in allowed_segment_extensions";

        assert!(super::should_retry_with_relaxed_hls_extensions(stderr));
    }

    #[test]
    fn does_not_retry_unrelated_probe_errors() {
        assert!(!super::should_retry_with_relaxed_hls_extensions(
            "Connection timed out"
        ));
    }

    #[test]
    fn retry_uses_hls_extension_compatibility_options() {
        let args =
            super::ffprobe_args("https://relay.example/hls?url=playlist", true, None);

        assert!(
            args.windows(2)
                .any(|pair| { pair == ["-allowed_extensions", "ALL"] })
        );
        assert!(
            args.windows(2)
                .any(|pair| { pair == ["-allowed_segment_extensions", "ALL"] })
        );
        assert!(
            args.windows(2)
                .any(|pair| { pair == ["-extension_picky", "0"] })
        );
    }
}

fn nonzero<T: Default + PartialOrd>(v: T) -> Option<T> {
    if v > T::default() { Some(v) } else { None }
}

fn normalize_lang(code: &str) -> &str {
    match code {
        "alb" => "sqi",
        "arm" => "hye",
        "baq" => "eus",
        "bur" => "mya",
        "chi" => "zho",
        "cze" => "ces",
        "dut" => "nld",
        "fre" => "fra",
        "geo" => "kat",
        "ger" => "deu",
        "gre" => "ell",
        "ice" => "isl",
        "mac" => "mkd",
        "mao" => "mri",
        "may" => "msa",
        "per" => "fas",
        "rum" => "ron",
        "slo" => "slk",
        "tib" => "bod",
        "wel" => "cym",
        other => other,
    }
}

fn first_to_upper(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        None => String::new(),
        Some(f) => {
            f.to_uppercase()
                .collect::<String>()
                + c.as_str()
        }
    }
}

fn video_resolution_text(width: Option<i64>, height: Option<i64>) -> Option<String> {
    match (width, height) {
        (Some(w), _) if w >= 3840 => Some("4K".into()),
        (_, Some(h)) if h >= 2160 => Some("4K".into()),
        (Some(w), _) if w >= 1920 => Some("1080p".into()),
        (_, Some(h)) if h >= 1080 => Some("1080p".into()),
        (Some(w), _) if w >= 1280 => Some("720p".into()),
        (_, Some(h)) if h >= 720 => Some("720p".into()),
        (Some(w), _) if w >= 720 => Some("480p".into()),
        (_, Some(h)) if h >= 480 => Some("480p".into()),
        (Some(_), _) | (_, Some(_)) => Some("SD".into()),
        _ => None,
    }
}

/// Conventional channel-layout name for a channel count, matching what
/// ffprobe's own `channel_layout` normally reports (and what Jellyfin shows)
/// — used only when the real `channel_layout` string isn't available, so a
/// stereo track doesn't get labelled the far less readable "2 ch".
fn channel_count_label(channels: i64) -> Option<&'static str> {
    match channels {
        1 => Some("Mono"),
        2 => Some("Stereo"),
        3 => Some("2.1"),
        4 => Some("4.0"),
        5 => Some("5.0"),
        6 => Some("5.1"),
        7 => Some("6.1"),
        8 => Some("7.1"),
        _ => None,
    }
}

fn append_tags_to_title(title: &str, tags: &[String]) -> String {
    let mut result = title.to_string();
    for tag in tags {
        if !title
            .to_ascii_lowercase()
            .contains(&tag.to_ascii_lowercase())
        {
            result.push_str(" - ");
            result.push_str(tag);
        }
    }
    result
}

#[derive(Default)]
pub(crate) struct StreamMeta<'a> {
    pub language: Option<&'a str>,
    pub codec: Option<&'a str>,
    pub profile: Option<&'a str>,
    pub channels: Option<i64>,
    pub channel_layout: Option<&'a str>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub video_range_type: Option<&'a api::VideoRangeType>,
    pub is_default: bool,
    pub is_forced: bool,
    pub is_external: bool,
    pub is_hearing_impaired: bool,
    pub title: Option<&'a str>,
}

pub(crate) fn display_title_audio(m: &StreamMeta) -> Option<String> {
    let mut attrs: Vec<String> = vec![];

    if let Some(lang) = m.language {
        let special = ["und", "mis", "zxx", "mul"];
        if !special.contains(
            &lang
                .to_ascii_lowercase()
                .as_str(),
        ) {
            let name = Language::from_str(lang)
                .ok()
                .map(|l| {
                    l.to_name()
                        .to_string()
                })
                .unwrap_or_else(|| lang.to_string());
            attrs.push(first_to_upper(&name));
        }
    }

    let profile_lc = m
        .profile
        .map(|p| p.to_ascii_lowercase());
    if let Some(ref p) = profile_lc {
        if p != "lc" {
            attrs.push(
                m.profile
                    .unwrap()
                    .to_string(),
            );
        }
    } else if let Some(codec) = m.codec {
        attrs.push(
            codec
                .parse::<AudioCodec>()
                .unwrap()
                .friendly_name()
                .to_string(),
        );
    }

    if let Some(layout) = m.channel_layout {
        attrs.push(first_to_upper(layout));
    } else if let Some(ch) = m.channels {
        attrs.push(
            channel_count_label(ch)
                .map(str::to_string)
                .unwrap_or_else(|| format!("{ch} ch")),
        );
    }

    if m.is_default {
        attrs.push("Default".into());
    }
    if m.is_external {
        attrs.push("External".into());
    }

    if let Some(title) = m.title {
        return Some(append_tags_to_title(title, &attrs));
    }
    if attrs.is_empty() {
        None
    } else {
        Some(attrs.join(" - "))
    }
}

/// Short dynamic-range label for a video version's title. SDR (and an
/// unknown range) is left out, so only HDR versions carry a label.
fn video_range_label(range: &api::VideoRangeType) -> Option<&'static str> {
    match range {
        api::VideoRangeType::Dovi
        | api::VideoRangeType::DoviWithHdr10
        | api::VideoRangeType::DoviWithHlg
        | api::VideoRangeType::DoviWithSdr
        | api::VideoRangeType::DoviWithEl
        | api::VideoRangeType::DoviWithHdr10Plus
        | api::VideoRangeType::DoviWithElHdr10Plus => Some("DV"),
        api::VideoRangeType::Hdr10 => Some("HDR10"),
        api::VideoRangeType::Hdr10Plus => Some("HDR10+"),
        api::VideoRangeType::Hlg => Some("HLG"),
        api::VideoRangeType::Sdr | api::VideoRangeType::Other => None,
    }
}

pub(crate) fn display_title_video(m: &StreamMeta) -> Option<String> {
    let mut attrs: Vec<String> = vec![];

    if let Some(res) = video_resolution_text(m.width, m.height) {
        attrs.push(res);
    }
    if let Some(codec) = m.codec {
        attrs.push(codec.to_ascii_uppercase());
    }
    if let Some(range) = m
        .video_range_type
        .and_then(video_range_label)
    {
        attrs.push(range.to_string());
    }

    if let Some(title) = m.title {
        return Some(append_tags_to_title(title, &attrs));
    }
    if attrs.is_empty() {
        None
    } else {
        Some(attrs.join(" "))
    }
}

pub(crate) fn display_title_subtitle(m: &StreamMeta) -> Option<String> {
    let mut attrs: Vec<String> = vec![];

    if let Some(lang) = m.language {
        let name = Language::from_str(lang)
            .ok()
            .map(|l| {
                l.to_name()
                    .to_string()
            })
            .unwrap_or_else(|| lang.to_string());
        attrs.push(first_to_upper(&name));
    } else {
        attrs.push("Und".into());
    }

    if m.is_hearing_impaired {
        attrs.push("Hearing Impaired".into());
    }
    if m.is_forced {
        attrs.push("Forced".into());
    }
    if let Some(codec) = m.codec {
        let display = codec
            .parse::<SubtitleCodec>()
            .map(|c| c.to_string())
            .unwrap_or_else(|_| codec.to_string());
        attrs.push(display.to_ascii_uppercase());
    }
    if m.is_external {
        attrs.push("External".into());
    }

    if attrs.is_empty() {
        None
    } else {
        Some(attrs.join(" - "))
    }
}

#[derive(Deserialize)]
struct FfprobeChapter {
    start_time: String,
    end_time: String,
    #[serde(default)]
    tags: HashMap<String, String>,
}

#[derive(Deserialize)]
struct FfprobeOutput {
    streams: Vec<FfprobeStream>,
    format: FfprobeFormat,
    #[serde(default)]
    chapters: Vec<FfprobeChapter>,
}

#[derive(Deserialize, Default)]
struct FfprobeDisposition {
    #[serde(default)]
    default: i64,
    #[serde(default)]
    forced: i64,
    #[serde(default)]
    hearing_impaired: i64,
    #[serde(default)]
    original: i64,
    #[serde(default)]
    attached_pic: i64,
}

#[derive(Deserialize)]
struct FfprobeStream {
    index: i64,
    codec_type: Option<String>,
    codec_name: Option<String>,
    codec_tag_string: Option<String>,
    profile: Option<String>,
    level: Option<f64>,
    refs: Option<i64>,
    is_avc: Option<FfprobeBool>,
    nal_length_size: Option<String>,
    width: Option<i64>,
    height: Option<i64>,
    bit_rate: Option<String>,
    avg_frame_rate: Option<String>,
    r_frame_rate: Option<String>,
    color_transfer: Option<String>,
    color_space: Option<String>,
    color_primaries: Option<String>,
    channels: Option<i64>,
    channel_layout: Option<String>,
    sample_rate: Option<String>,
    pix_fmt: Option<String>,
    bits_per_sample: Option<i64>,
    bits_per_raw_sample: Option<String>,
    #[serde(default)]
    side_data_list: Vec<FfprobeSideData>,
    #[serde(default)]
    tags: HashMap<String, String>,
    #[serde(default)]
    disposition: FfprobeDisposition,
}

#[derive(Deserialize)]
struct FfprobeSideData {
    side_data_type: Option<String>,
    rotation: Option<i64>,
    // The "DOVI configuration record": from the dvcC/dvvC box of an MP4 or
    // the block addition mapping of a Matroska file.
    dv_version_major: Option<i64>,
    dv_version_minor: Option<i64>,
    dv_profile: Option<i64>,
    dv_level: Option<i64>,
    rpu_present_flag: Option<i64>,
    el_present_flag: Option<i64>,
    bl_present_flag: Option<i64>,
    dv_bl_signal_compatibility_id: Option<i64>,
}

impl FfprobeStream {
    fn dolby_vision(&self) -> Option<&FfprobeSideData> {
        self.side_data_list
            .iter()
            .find(|data| {
                data.side_data_type
                    .as_deref()
                    == Some("DOVI configuration record")
                    || data
                        .dv_profile
                        .is_some()
            })
    }

    fn rotation(&self) -> Option<i64> {
        self.side_data_list
            .iter()
            .find_map(|data| data.rotation)
            .or_else(|| {
                self.tags
                    .get("rotate")
                    .and_then(|value| {
                        value
                            .parse()
                            .ok()
                    })
            })
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum FfprobeBool {
    Bool(bool),
    String(String),
    Integer(i64),
}

impl FfprobeBool {
    fn value(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            Self::String(value)
                if value.eq_ignore_ascii_case("true") || value == "1" =>
            {
                Some(true)
            }
            Self::String(value)
                if value.eq_ignore_ascii_case("false") || value == "0" =>
            {
                Some(false)
            }
            Self::String(_) => None,
            Self::Integer(value) => Some(*value != 0),
        }
    }
}

/// A video stream's bit depth: its `BitDepth`, or else derived from its
/// `PixelFormat` (remote probe data often carries only the latter, or a
/// `BitDepth` of 0 for unknown).
pub(crate) fn stream_bit_depth(stream: &remux_sdks::remux::MediaStream) -> Option<i64> {
    stream
        .bit_depth
        .filter(|&d| d > 0)
        .or_else(|| {
            stream
                .pixel_format
                .as_deref()
                .and_then(bit_depth_from_pix_fmt)
        })
}

/// Derive bit depth from a pixel format string (e.g. "yuv420p10le" → 10, "yuv420p" → 8).
pub(crate) fn bit_depth_from_pix_fmt(pix_fmt: &str) -> Option<i64> {
    // Check for explicit bit-depth suffixes: 9, 10, 12, 14, 16
    for depth in [16u8, 14, 12, 10, 9] {
        if pix_fmt.contains(&depth.to_string()) {
            return Some(depth as i64);
        }
    }
    // Standard 8-bit formats have no numeric suffix
    if !pix_fmt.is_empty() { Some(8) } else { None }
}

#[derive(Deserialize)]
struct FfprobeFormat {
    duration: Option<String>,
    format_name: Option<String>,
    bit_rate: Option<String>,
    size: Option<String>,
}

fn parse_frame_rate(s: &str) -> Option<f64> {
    let mut parts = s.splitn(2, '/');
    let num: f64 = parts
        .next()?
        .parse()
        .ok()?;
    let den: f64 = parts
        .next()
        .unwrap_or("1")
        .parse()
        .ok()?;
    if den == 0.0 {
        return None;
    }
    let fps = num / den;
    if fps > 0.0 { Some(fps) } else { None }
}

/// The segment a chapter marks, when its whole title names one. Blu-ray
/// chapters are mostly scene titles, so a word inside one proves nothing:
/// Toy Story's "Opening Credits" and Blade Runner's "Credits and Forward"
/// open the film, and "The Buzz Lightyear Commercial" is a scene. Releases
/// carry no ads, so no chapter is a commercial.
fn chapter_title_to_type(title: &str) -> Option<MediaSegmentType> {
    let lower = title.to_lowercase();
    let words: Vec<&str> = lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .skip_while(|w| {
            *w == "chapter"
                || w.chars()
                    .all(|c| c.is_ascii_digit())
        })
        .collect();
    match words
        .join(" ")
        .as_str()
    {
        "intro" | "opening" | "op" | "opening credits" | "opening titles"
        | "opening theme" | "title sequence" | "intro start" | "intro starting" => {
            Some(MediaSegmentType::Intro)
        }
        "recap" | "previously" => Some(MediaSegmentType::Recap),
        t if t.starts_with("previously on") => Some(MediaSegmentType::Recap),
        // MAX releases mark where a segment starts: "Intro", "Intro End",
        // "Credits Starting", then an "End Credits" chapter at the last frame.
        "outro" | "ending" | "ed" | "credits" | "end credits" | "ending credits"
        | "closing credits" | "end titles" | "credits starting" | "credits start" => {
            Some(MediaSegmentType::Outro)
        }
        "preview" | "next episode" | "next time" | "next episode preview" => {
            Some(MediaSegmentType::Preview)
        }
        _ => None,
    }
}

/// A chapter shorter than this marks a point, not a segment: The Pitt's
/// "End Credits" is the file's last 25 ms.
const MIN_CHAPTER_SEGMENT_TICKS: i64 = 10_000_000;

/// `segments` without what no release's chapters can mean: a commercial,
/// credits that start in the first half, or a segment under a second. Probes
/// saved before the title matching above still carry them.
pub(crate) fn plausible_chapter_segments(
    mut segments: MediaSegments,
    run_time_ticks: Option<i64>,
) -> MediaSegments {
    segments.commercial = None;
    for segment in [
        &mut segments.intro,
        &mut segments.outro,
        &mut segments.recap,
        &mut segments.preview,
    ] {
        if segment
            .as_ref()
            .is_some_and(|s| s.end_ticks - s.start_ticks < MIN_CHAPTER_SEGMENT_TICKS)
        {
            *segment = None;
        }
    }
    if segments
        .outro
        .as_ref()
        .is_some_and(|outro| {
            run_time_ticks.is_none_or(|runtime| outro.start_ticks < runtime / 2)
        })
    {
        segments.outro = None;
    }
    segments
}

fn chapters_to_segments(chapters: &[FfprobeChapter]) -> MediaSegments {
    let mut segs = MediaSegments {
        whole_titles: true,
        ..Default::default()
    };
    for ch in chapters {
        let title = ch
            .tags
            .get("title")
            .map(|s| s.as_str())
            .unwrap_or("");
        let Some(kind) = chapter_title_to_type(title) else {
            continue;
        };
        let Some(start) = ch
            .start_time
            .to_ticks(TickUnit::Seconds)
        else {
            continue;
        };
        let Some(end) = ch
            .end_time
            .to_ticks(TickUnit::Seconds)
        else {
            continue;
        };
        if end - start < MIN_CHAPTER_SEGMENT_TICKS {
            continue;
        }
        let seg = Segment {
            start_ticks: start,
            end_ticks: end,
        };
        match kind {
            MediaSegmentType::Intro
                if segs
                    .intro
                    .is_none() =>
            {
                segs.intro = Some(seg)
            }
            MediaSegmentType::Outro
                if segs
                    .outro
                    .is_none() =>
            {
                segs.outro = Some(seg)
            }
            MediaSegmentType::Recap
                if segs
                    .recap
                    .is_none() =>
            {
                segs.recap = Some(seg)
            }
            MediaSegmentType::Preview
                if segs
                    .preview
                    .is_none() =>
            {
                segs.preview = Some(seg)
            }
            MediaSegmentType::Commercial
                if segs
                    .commercial
                    .is_none() =>
            {
                segs.commercial = Some(seg)
            }
            _ => {}
        }
    }
    segs
}

/// When a single video stream has no per-stream bitrate but all audio streams do,
/// estimate it as container total minus summed audio bitrates (mirrors Jellyfin).
fn apply_video_bitrate_fallback(
    streams: &mut Vec<api::MediaStream>,
    total_bitrate: Option<i64>,
) {
    let Some(total) = total_bitrate else { return };
    let video_indices: Vec<usize> = streams
        .iter()
        .enumerate()
        .filter(|(_, s)| {
            matches!(s.type_, api::MediaStreamType::Video)
                && s.bit_rate
                    .is_none()
        })
        .map(|(i, _)| i)
        .collect();
    if video_indices.len() != 1 {
        return;
    }
    // Mirror Jellyfin: subtract all non-video, non-external streams (not just audio).
    // audioBitratesKnown check: all audio streams must have a known bitrate.
    let non_video: Vec<&api::MediaStream> = streams
        .iter()
        .filter(|s| !matches!(s.type_, api::MediaStreamType::Video) && !s.is_external)
        .collect();
    let audio_all_known = non_video
        .iter()
        .filter(|s| matches!(s.type_, api::MediaStreamType::Audio))
        .all(|s| {
            s.bit_rate
                .is_some()
        });
    if audio_all_known {
        let other_sum: i64 = non_video
            .iter()
            .map(|s| {
                s.bit_rate
                    .unwrap_or(0)
            })
            .sum();
        let estimated = total - other_sum;
        if estimated > 0 {
            streams[video_indices[0]].bit_rate = Some(estimated);
        }
    }
}

/// Reduces an HTTP(S) URL to `scheme://host[:port]/…` for logs and errors:
/// signed query tokens, credentials and path segments can all be secrets.
/// Filesystem paths and other inputs pass through unchanged.
pub(crate) fn redact_url(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(parsed) if matches!(parsed.scheme(), "http" | "https") => {
            let host = parsed
                .host_str()
                .unwrap_or("");
            match parsed.port() {
                Some(port) => format!("{}://{host}:{port}/…", parsed.scheme()),
                None => format!("{}://{host}/…", parsed.scheme()),
            }
        }
        _ => url.to_string(),
    }
}

/// [`redact_url`] for every HTTP(S) URL inside a command line or a line of
/// tool output, e.g. ffmpeg's `Input #0, …, from 'http://…'`.
pub(crate) fn redact_urls_in(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = ["http://", "https://"]
        .iter()
        .filter_map(|scheme| rest.find(scheme))
        .min()
    {
        out.push_str(&rest[..start]);
        let tail = &rest[start..];
        let end = tail
            .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | ','))
            .unwrap_or(tail.len());
        let url = &tail[..end];
        let shown = redact_url(url);
        // An unparseable URL comes back as is; never let it through.
        if shown == url {
            out.push_str(
                &url[..url
                    .find("//")
                    .map_or(0, |i| i + 2)],
            );
            out.push('…');
        } else {
            out.push_str(&shown);
        }
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

/// Kill and reap ffprobe when its deadline expires or another probe wins.
fn run_ffprobe(
    args: &[String],
    deadline: Option<std::time::Instant>,
    cancel: &CancellationToken,
) -> Result<std::process::Output> {
    use std::{io::Read, process::Stdio};

    // A blocking task may still be queued when the cascade ends.
    anyhow::ensure!(!cancel.is_cancelled(), "ffprobe cancelled");
    let mut child = std::process::Command::new(crate::tools::ffprobe())
        .args(args)
        .hide_console()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| anyhow!("Failed to run ffprobe: {}", e))?;

    fn drain<R: Read + Send + 'static>(
        pipe: Option<R>,
    ) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut buf);
            }
            buf
        })
    }
    let stdout = drain(
        child
            .stdout
            .take(),
    );
    let stderr = drain(
        child
            .stderr
            .take(),
    );

    let status = loop {
        if let Some(status) = child.try_wait()? {
            break Some(status);
        }
        if cancel.is_cancelled()
            || deadline.is_some_and(|d| std::time::Instant::now() >= d)
        {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    };
    let stdout = stdout
        .join()
        .unwrap_or_default();
    let stderr = stderr
        .join()
        .unwrap_or_default();
    match status {
        Some(status) => Ok(std::process::Output {
            status,
            stdout,
            stderr,
        }),
        None if cancel.is_cancelled() => Err(anyhow!("ffprobe cancelled")),
        None => Err(anyhow!("ffprobe timed out")),
    }
}

/// Probe a media URL with ffprobe and return a Jellyfin `MediaSourceInfo`
/// alongside any chapter-derived `MediaSegments`.
pub fn probe_media(url: &str) -> Result<(api::MediaSourceInfo, MediaSegments)> {
    probe_media_with(url, None, None)
}

/// `headers` is an ffmpeg `-headers` value (`"Name: value\r\n"` lines) sent with
/// HTTP requests, e.g. for a WebDAV source that needs basic auth. `timeout`
/// bounds the whole probe; ffprobe is killed when it expires.
pub fn probe_media_with(
    url: &str,
    headers: Option<&str>,
    timeout: Option<std::time::Duration>,
) -> Result<(api::MediaSourceInfo, MediaSegments)> {
    probe_media_cancellable(url, headers, timeout, &CancellationToken::new())
}

fn probe_media_cancellable(
    url: &str,
    headers: Option<&str>,
    timeout: Option<std::time::Duration>,
    cancel: &CancellationToken,
) -> Result<(api::MediaSourceInfo, MediaSegments)> {
    let shown = redact_url(url);
    debug!(url = %shown, "probing media");
    let deadline = timeout.map(|t| std::time::Instant::now() + t);

    let mut output = run_ffprobe(&ffprobe_args(url, false, headers), deadline, cancel)?;

    if !output
        .status
        .success()
        && should_retry_with_relaxed_hls_extensions(&String::from_utf8_lossy(
            &output.stderr,
        ))
    {
        output = run_ffprobe(&ffprobe_args(url, true, headers), deadline, cancel)?;
    }

    if !output
        .status
        .success()
    {
        let stderr = String::from_utf8_lossy(&output.stderr).replace(url, &shown);
        return Err(anyhow!("ffprobe failed for {}: {}", shown, stderr));
    }

    let probe: FfprobeOutput = serde_json::from_slice(&output.stdout)
        .map_err(|e| anyhow!("Failed to parse ffprobe output: {}", e))?;

    let run_time_ticks = probe
        .format
        .duration
        .as_deref()
        .and_then(|s| {
            s.parse::<f64>()
                .ok()
        })
        .map(|secs| (secs * 1_000_000.0) as i64) // → µs
        .and_then(nonzero)
        .map(|us| us * 10); // µs → 100ns ticks

    let container = probe
        .format
        .format_name
        .as_deref()
        .and_then(|s| {
            s.split(',')
                .next()
        })
        .and_then(|s| {
            s.parse::<remux_sdks::remux::VideoContainer>()
                .ok()
        })
        .map(|c| c.canonical());

    let overall_bitrate = probe
        .format
        .bit_rate
        .as_deref()
        .and_then(|s| {
            s.parse::<i64>()
                .ok()
        })
        .and_then(nonzero);

    let file_size = probe
        .format
        .size
        .as_deref()
        .and_then(|s| {
            s.parse::<i64>()
                .ok()
        })
        .and_then(nonzero);

    debug!(?run_time_ticks, ?container, "probe container info");

    let mut streams: Vec<api::MediaStream> = Vec::new();
    let mut video_idx: i64 = 0;
    let mut attachments: Vec<api::MediaAttachment> = Vec::new();

    for s in &probe.streams {
        let codec_type = s
            .codec_type
            .as_deref()
            .unwrap_or("");
        let language = s
            .tags
            .get("language")
            .map(|s| normalize_lang(s.as_str()));
        // Deliberately not reading the container's embedded stream `tags:title`
        // — some release groups stuff their own branding/tag into it (e.g.
        // "BEN.THE.MEN"), which then leaked both into the API's raw Title
        // field and into DisplayTitle via append_tags_to_title. DisplayTitle
        // is built purely from real attributes (resolution/codec/etc.) for
        // every stream type now, matching what subtitles already did.

        match codec_type {
            "video" => {
                // Skip attached pictures (embedded cover art). They are not playable
                // video streams, and having two Type:Video entries confuses clients
                // that look for the primary video stream.
                if s.disposition
                    .attached_pic
                    != 0
                {
                    continue;
                }
                let bitrate = s
                    .bit_rate
                    .as_deref()
                    .and_then(|b| {
                        b.parse::<i64>()
                            .ok()
                    })
                    .and_then(nonzero);
                // Prefer r_frame_rate (exact) then avg_frame_rate for display/segment math.
                let fps = s
                    .r_frame_rate
                    .as_deref()
                    .and_then(parse_frame_rate)
                    .or_else(|| {
                        s.avg_frame_rate
                            .as_deref()
                            .and_then(parse_frame_rate)
                    });
                let raw_codec = s
                    .codec_name
                    .clone()
                    .unwrap_or_default();
                let codec = raw_codec
                    .parse::<VideoCodec>()
                    .unwrap()
                    .to_string();
                let is_default = video_idx == 0;
                let is_forced = s
                    .disposition
                    .forced
                    != 0;

                // The range from the colour transfer and the Dolby Vision
                // configuration, as Jellyfin names it.
                let dolby_vision = s.dolby_vision();
                let colour = api::MediaStream {
                    type_: api::MediaStreamType::Video,
                    codec_tag: s
                        .codec_tag_string
                        .clone(),
                    color_transfer: s
                        .color_transfer
                        .clone(),
                    color_space: s
                        .color_space
                        .clone(),
                    color_primaries: s
                        .color_primaries
                        .clone(),
                    dv_version_major: dolby_vision.and_then(|dv| dv.dv_version_major),
                    dv_version_minor: dolby_vision.and_then(|dv| dv.dv_version_minor),
                    dv_profile: dolby_vision.and_then(|dv| dv.dv_profile),
                    dv_level: dolby_vision.and_then(|dv| dv.dv_level),
                    rpu_present_flag: dolby_vision.and_then(|dv| dv.rpu_present_flag),
                    el_present_flag: dolby_vision.and_then(|dv| dv.el_present_flag),
                    bl_present_flag: dolby_vision.and_then(|dv| dv.bl_present_flag),
                    dv_bl_signal_compatibility_id: dolby_vision
                        .and_then(|dv| dv.dv_bl_signal_compatibility_id),
                    ..Default::default()
                };
                let (video_range, video_range_type) = colour.video_color_range();

                let meta = StreamMeta {
                    language,
                    codec: Some(&codec),
                    profile: s
                        .profile
                        .as_deref(),
                    channels: None,
                    channel_layout: None,
                    width: s
                        .width
                        .and_then(nonzero),
                    height: s
                        .height
                        .and_then(nonzero),
                    video_range_type: Some(&video_range_type),
                    is_default,
                    is_forced,
                    is_external: false,
                    is_hearing_impaired: false,
                    title: None,
                };

                let bit_depth = s
                    .bits_per_raw_sample
                    .as_deref()
                    .and_then(|b| {
                        b.parse::<i64>()
                            .ok()
                    })
                    .filter(|&b| b > 0)
                    .or_else(|| {
                        s.pix_fmt
                            .as_deref()
                            .and_then(bit_depth_from_pix_fmt)
                    });
                streams.push(api::MediaStream {
                    type_: api::MediaStreamType::Video,
                    index: s.index,
                    codec: Some(codec.clone()),
                    codec_tag: s
                        .codec_tag_string
                        .clone(),
                    profile: s
                        .profile
                        .clone(),
                    level: s.level,
                    // ffprobe reports zero when the reference-frame count is
                    // unknown. Jellyfin treats that as absent rather than as a
                    // real value that could satisfy a device limit.
                    ref_frames: s
                        .refs
                        .and_then(nonzero),
                    width: meta.width,
                    height: meta.height,
                    bit_rate: bitrate,
                    bit_depth,
                    average_frame_rate: fps
                        .map(|f| f as f32)
                        .and_then(nonzero),
                    real_frame_rate: fps
                        .map(|f| f as f32)
                        .and_then(nonzero),
                    is_default: is_default,
                    is_forced,
                    is_avc: s
                        .is_avc
                        .as_ref()
                        .and_then(FfprobeBool::value),
                    nal_length_size: s
                        .nal_length_size
                        .clone(),
                    rotation: s.rotation(),
                    time_base: Some("1/1000".to_string()),
                    audio_spatial_format: Some("None".to_string()),
                    video_range: Some(video_range),
                    video_range_type: Some(video_range_type),
                    display_title: display_title_video(&meta),
                    language: language.map(str::to_string),
                    title: None,
                    color_transfer: colour.color_transfer,
                    color_space: colour.color_space,
                    color_primaries: colour.color_primaries,
                    dv_version_major: colour.dv_version_major,
                    dv_version_minor: colour.dv_version_minor,
                    dv_profile: colour.dv_profile,
                    dv_level: colour.dv_level,
                    rpu_present_flag: colour.rpu_present_flag,
                    el_present_flag: colour.el_present_flag,
                    bl_present_flag: colour.bl_present_flag,
                    dv_bl_signal_compatibility_id: colour.dv_bl_signal_compatibility_id,
                    ..Default::default()
                });
                video_idx += 1;
            }
            "audio" => {
                let bitrate = s
                    .bit_rate
                    .as_deref()
                    .and_then(|b| {
                        b.parse::<i64>()
                            .ok()
                    })
                    .and_then(nonzero);
                let channels = s
                    .channels
                    .and_then(nonzero);
                let sample_rate = s
                    .sample_rate
                    .as_deref()
                    .and_then(|sr| {
                        sr.parse::<i64>()
                            .ok()
                    })
                    .and_then(nonzero);
                let raw_codec = s
                    .codec_name
                    .clone()
                    .unwrap_or_default();
                let codec = raw_codec
                    .parse::<AudioCodec>()
                    .unwrap()
                    .to_string();
                // Only the container's real disposition flag counts as a default;
                // no first-of-type synthesis (an unflagged track has no default).
                let is_default = s
                    .disposition
                    .default
                    != 0;
                let is_forced = s
                    .disposition
                    .forced
                    != 0;
                let channel_layout = s
                    .channel_layout
                    .as_deref();
                let bit_depth = s
                    .bits_per_sample
                    .and_then(nonzero)
                    .or_else(|| {
                        s.bits_per_raw_sample
                            .as_deref()
                            .and_then(|value| {
                                value
                                    .parse::<i64>()
                                    .ok()
                            })
                            .and_then(nonzero)
                    });

                let meta = StreamMeta {
                    language,
                    codec: Some(&codec),
                    profile: s
                        .profile
                        .as_deref(),
                    channels,
                    channel_layout,
                    width: None,
                    height: None,
                    video_range_type: None,
                    is_default,
                    is_forced,
                    is_external: false,
                    is_hearing_impaired: false,
                    title: None,
                };

                streams.push(api::MediaStream {
                    type_: api::MediaStreamType::Audio,
                    index: s.index,
                    codec: Some(codec.clone()),
                    channels,
                    channel_layout: channel_layout.map(str::to_string),
                    sample_rate,
                    bit_rate: bitrate,
                    bit_depth,
                    profile: s
                        .profile
                        .clone(),
                    is_default: is_default,
                    is_forced,
                    is_original: s
                        .disposition
                        .original
                        != 0,
                    is_avc: Some(false),
                    time_base: Some("1/1000".to_string()),
                    video_range: Some(api::VideoRange::Other),
                    video_range_type: Some(api::VideoRangeType::Other),
                    audio_spatial_format: Some("None".to_string()),
                    localized_default: Some("Default".to_string()),
                    localized_external: Some("External".to_string()),
                    display_title: display_title_audio(&meta),
                    language: language.map(str::to_string),
                    title: None,
                    ..Default::default()
                });
            }
            "subtitle" => {
                let raw_codec = s
                    .codec_name
                    .clone()
                    .unwrap_or_default();
                let parsed_codec = raw_codec
                    .parse::<SubtitleCodec>()
                    .ok();
                let codec = parsed_codec
                    .as_ref()
                    .map(|c| c.to_string())
                    .unwrap_or(raw_codec);
                let is_image = parsed_codec
                    .as_ref()
                    .map(SubtitleCodec::is_image)
                    .unwrap_or(false);
                let delivery_method = if is_image {
                    Some(api::SubtitleDeliveryMethod::Embed)
                } else {
                    None
                };
                // Only the container's real disposition flag counts as a default;
                // no first-of-type synthesis (an unflagged track has no default).
                let is_default = s
                    .disposition
                    .default
                    != 0;
                // The title itself stays unread (see above); it only adds the
                // forced and hearing-impaired flags a release names there but
                // left unset.
                let title = s
                    .tags
                    .get("title")
                    .map(String::as_str);
                let is_forced = s
                    .disposition
                    .forced
                    != 0
                    || title.is_some_and(api::MediaStream::title_marks_forced);
                let is_hearing_impaired = s
                    .disposition
                    .hearing_impaired
                    != 0
                    || title
                        .is_some_and(api::MediaStream::title_marks_hearing_impaired);

                let meta = StreamMeta {
                    language,
                    codec: Some(&codec),
                    profile: None,
                    channels: None,
                    channel_layout: None,
                    width: None,
                    height: None,
                    video_range_type: None,
                    is_default,
                    is_forced,
                    is_external: false,
                    is_hearing_impaired,
                    title: None,
                };

                let mut stream = api::MediaStream {
                    type_: api::MediaStreamType::Subtitle,
                    index: s.index,
                    codec: Some(codec.clone()),
                    is_default: is_default,
                    is_forced,
                    is_hearing_impaired,
                    is_original: s
                        .disposition
                        .original
                        != 0,
                    is_avc: Some(false),
                    time_base: Some("1/1000".to_string()),
                    video_range: Some(api::VideoRange::Other),
                    video_range_type: Some(api::VideoRangeType::Other),
                    audio_spatial_format: Some("None".to_string()),
                    localized_undefined: Some("Undefined".to_string()),
                    localized_default: Some("Default".to_string()),
                    localized_forced: Some("Forced".to_string()),
                    localized_external: Some("External".to_string()),
                    localized_hearing_impaired: Some("Hearing Impaired".to_string()),
                    display_title: display_title_subtitle(&meta),
                    language: language.map(str::to_string),
                    title: None,
                    supports_external_stream: true,
                    delivery_method,
                    ..Default::default()
                };
                stream.is_text_subtitle_stream = stream.is_text_subtitle_stream();
                streams.push(stream);
            }
            "attachment" => {
                attachments.push(api::MediaAttachment {
                    index: s.index,
                    codec: s
                        .codec_name
                        .clone(),
                    codec_tag: s
                        .codec_tag_string
                        .clone(),
                    file_name: s
                        .tags
                        .get("filename")
                        .cloned(),
                    mime_type: s
                        .tags
                        .get("mimetype")
                        .cloned(),
                    comment: s
                        .tags
                        .get("comment")
                        .cloned(),
                    ..Default::default()
                });
            }
            _ => {}
        }
    }

    apply_video_bitrate_fallback(&mut streams, overall_bitrate);

    // NOTE: `default_audio_stream_index` / `default_subtitle_stream_index` are
    // deliberately NOT computed here. They are derived, per-request API values
    // (see `MediaSourceInfo::resolve_default_streams`) and must not be persisted
    // in probe data. The per-stream `is_default` flags above are the container
    // facts that derivation builds on.

    let segments = chapters_to_segments(&probe.chapters);

    Ok((
        api::MediaSourceInfo {
            media_streams: streams,
            media_attachments: Some(attachments),
            container,
            run_time_ticks,
            bitrate: overall_bitrate,
            size: file_size,
            remux: Some(api::MediaSourceRemuxInfo {
                source: Some(api::ProbeOrigin::Ffprobe),
                ..Default::default()
            }),
            ..Default::default()
        },
        segments,
    ))
}

/// Returns the top-level Movie/Episode/Track to use for stream enumeration.
///
/// When `media_source_id` points to a Stream child record, `resolver.stream`
/// resolves to that child (kind=Stream), not the parent episode. Enumerating
/// streams from a Stream record yields only 1 result — the bug that produced
/// "tried 1 of 1 streams" even though the episode had many. This function
/// always returns a top-level item, loading by `id` when `media` is a child.
pub(crate) async fn resolve_stream_root(
    media: &db::Media,
    id: Uuid,
    db: &sqlx::SqlitePool,
) -> db::Media {
    if matches!(
        media.kind,
        db::MediaKind::Movie | db::MediaKind::Episode | db::MediaKind::Track
    ) {
        media.clone()
    } else {
        db::Media::get_by_id(db, &id)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| media.clone())
    }
}

/// Cache-freshness rules for persisted probe data.
pub(crate) trait ProbeDataExt {
    /// Whether this cache predates metadata required for H.264 device-profile
    /// matching, or holds a chapter segment read from a point marker, and
    /// should receive one local ffprobe refresh.
    fn needs_reprobe(&self) -> bool;
}

impl ProbeDataExt for api::MediaSourceInfo {
    fn needs_reprobe(&self) -> bool {
        if self.is_filename_guess() {
            return false;
        }
        // d93a8acd served a MAX release's last-frame "End Credits" chapter as
        // its credits and saved only the segments: read the chapters again.
        if self
            .segments
            .as_ref()
            .filter(|segments| segments.whole_titles)
            .is_some_and(|segments| {
                [
                    &segments.intro,
                    &segments.outro,
                    &segments.recap,
                    &segments.preview,
                ]
                .into_iter()
                .flatten()
                .any(|s| s.end_ticks - s.start_ticks < MIN_CHAPTER_SEGMENT_TICKS)
            })
        {
            return true;
        }
        let Some(video) = self.video_stream() else {
            return false;
        };
        let origin = self
            .remux
            .as_ref()
            .and_then(|remux| remux.source);
        video
            .codec
            .as_deref()
            .and_then(VideoCodec::parse_known)
            .is_some_and(|codec| codec == VideoCodec::H264)
            && video
                .ref_frames
                .is_none_or(|frames| frames <= 0)
            && origin != Some(api::ProbeOrigin::Ffprobe)
    }
}

/// Whether cached `probe_data` counts as a completed probe that a playback
/// request may reuse instead of running ffprobe again. A filename guess
/// (`ProbeOrigin::FilenameGuess`) is never a completed probe — it must not
/// block a real ffprobe attempt, even if it happens to carry a "video stream".
fn is_reusable_probe_cache(cached: &api::MediaSourceInfo) -> bool {
    let Some(_video) = cached.video_stream() else {
        return false;
    };
    if cached.is_filename_guess() {
        return false;
    }
    // H.264 compatibility rules need RefFrames. RemuxDB or other imported
    // metadata that lacks it gets one local probe; a local ffprobe result is
    // accepted even when ffprobe genuinely could not determine the value.
    if cached.needs_reprobe() {
        return false;
    }

    true
}

fn can_fallback_to_stale_probe_cache(cached: &api::MediaSourceInfo) -> bool {
    !is_reusable_probe_cache(cached)
        && !cached.is_filename_guess()
        && (cached
            .video_stream()
            .is_some()
            || cached
                .audio_stream()
                .is_some())
}

/// How long a probe of another file than listed is reused before probing
/// again, in case the resolver now serves the listed file.
const MISMATCHED_PROBE_TTL: std::time::Duration =
    std::time::Duration::from_secs(10 * 60);

fn mismatched_probe_key(stream: &db::Media) -> String {
    let listed = stream
        .stream_info
        .as_ref()
        .and_then(|si| si.size)
        .unwrap_or_default();
    format!("probe_mismatch:{}:{listed}", stream.id)
}

/// A probe of another file than listed is reused only while its marker
/// lasts, so a later probe of the listed file replaces it and reaches RemuxDB.
fn reuses_cached_probe(
    stream: &db::Media,
    cached: &api::MediaSourceInfo,
    store: &remux_utils::Store,
) -> bool {
    is_reusable_probe_cache(cached)
        && (!stream
            .stream_info
            .as_ref()
            .is_some_and(|si| si.is_other_file(cached.size))
            || store
                .get::<()>(mismatched_probe_key(stream))
                .is_some())
}

/// Whether `probe_stream` ran ffprobe for this request; only then is the
/// result new to RemuxDB. Stored metadata and filename guesses are `Cached`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    Cached,
    Probed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeMode {
    Foreground,
    Prefetch,
}

impl ProbeMode {
    fn headers(self, stream: &db::Media, url: &str, port: u16) -> Option<String> {
        let descriptor = &stream
            .stream_info
            .as_ref()?
            .descriptor;
        // Mark only our signed torrent proxy URL, never an add-on's URL.
        if self == Self::Prefetch
            && matches!(descriptor, crate::stream::StreamDescriptor::Torrent { .. })
            && url == descriptor.server_input(stream.id, port)
        {
            return Some("X-Remux-Prefetch: 1\r\n".into());
        }
        descriptor.request_headers_string()
    }
}

/// How long a probe may run, by the kind of source it reads.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ProbeTimeouts {
    pub http: u64,
    pub p2p: u64,
}

impl ProbeTimeouts {
    fn of(&self, stream: &db::Media) -> u64 {
        if stream
            .stream_info
            .as_ref()
            .is_some_and(|si| si.is_p2p())
        {
            self.p2p
        } else {
            self.http
        }
    }
}

/// Probes running now, by the stream they started from.
static PROBE_LOCKS: crate::keyed_lock::KeyedLock<Uuid> =
    crate::keyed_lock::KeyedLock::new();

/// How long a stream that failed its probe keeps pointing at the release that
/// stood in for it. Long enough to cover the item page's prefetch and the
/// Play that follows; short enough that a host back up gets its turn again.
const PROBE_FALLBACK_TTL: std::time::Duration = std::time::Duration::from_secs(15 * 60);

fn probe_fallback_key(stream: Uuid) -> String {
    format!("probe_fallback:{stream}")
}

/// The release a recent probe of `stream` fell back to, while remembered.
pub(crate) fn remembered_fallback_id(
    store: &remux_utils::Store,
    stream: Uuid,
) -> Option<Uuid> {
    store
        .get::<Uuid>(probe_fallback_key(stream))
        .map(|id| *id)
}

/// The stream's saved probe, when it can be served as is.
async fn cached_probe(
    stream: &db::Media,
    store: &remux_utils::Store,
) -> Option<(api::MediaSourceInfo, db::Media, ProbeOutcome)> {
    let cached = stream
        .probe_data
        .as_ref()?;
    if !reuses_cached_probe(stream, cached, store) {
        debug!(id = %stream.id, "probe cache stale, filename-guess only or of another file, re-probing");
        return None;
    }
    let alive = match stream
        .stream_info
        .as_ref()
        .map(|si| &si.descriptor)
    {
        Some(d) => {
            d.is_alive()
                .await
        }
        None => true,
    };
    if !alive {
        debug!(id = %stream.id, "probe cache hit but url dead, falling through to fallback");
        return None;
    }
    debug!(id = %stream.id, "probe cache hit, url alive");
    let mut info = api::MediaSourceInfo::from(stream.clone());
    apply_video_bitrate_fallback(&mut info.media_streams, info.bitrate);
    Some((info, stream.clone(), ProbeOutcome::Cached))
}

/// The release a recent probe of `stream` fell back to, when its probe is
/// saved. Without it every PlaybackInfo would try the failing stream again
/// first, which costs up to its whole timeout.
async fn remembered_fallback(
    stream: &db::Media,
    fallbacks: &[(db::Media, String)],
    db: &sqlx::SqlitePool,
    store: &remux_utils::Store,
) -> Option<(api::MediaSourceInfo, db::Media, ProbeOutcome)> {
    let id = *store.get::<Uuid>(probe_fallback_key(stream.id))?;
    let (listed, _) = fallbacks
        .iter()
        .find(|(candidate, _)| candidate.id == id)?;
    // The pool was loaded before that probe saved its result.
    let saved = db::Media::get_by_id(db, &id)
        .await
        .ok()
        .flatten()?;
    let effective = db::Media {
        probe_data: saved.probe_data,
        ..listed.clone()
    };
    let hit = cached_probe(&effective, store).await?;
    debug!(id = %stream.id, fallback = %id, "reusing the release a recent probe fell back to");
    Some(hit)
}

/// Resolve probe data for a single source: cache hit → skip → live probe with fallback.
pub(crate) async fn probe_stream(
    stream: &db::Media,
    url_opt: Option<String>,
    skip_probe: bool,
    mode: ProbeMode,
    timeouts: ProbeTimeouts,
    auto_next_stream: bool,
    max_retries: usize,
    probe_pool: &[db::Media],
    restrict_resolution: bool,
    port: u16,
    db: &sqlx::SqlitePool,
    store: &remux_utils::Store,
) -> axum_anyhow::ApiResult<(api::MediaSourceInfo, db::Media, ProbeOutcome)> {
    if skip_probe {
        let mut info = api::MediaSourceInfo::from(stream.clone());
        // No real probe (RemuxDB miss, and this candidate isn't the one that
        // gets an actual ffprobe) — best-effort fill from the release filename
        // so ranking/display aren't comparing against a blank slate. Tagged
        // FilenameGuess by `apply_filename_guess`, so it never counts as a
        // completed probe (see `is_reusable_probe_cache` above).
        if apply_filename_guess(&mut info, stream) {
            let persisted = crate::conversions::filename_guess_persist_payload(&info);
            if let Err(e) =
                db::Media::save_probe_guess(db, &stream.id, &persisted).await
            {
                warn!(id = %stream.id, error = %e, "failed to persist filename-guessed probe data");
            }
        }
        return Ok((info, stream.clone(), ProbeOutcome::Cached));
    }
    // A reusable probe of another file still beats failing playback.
    let can_fallback_to_stale = stream
        .probe_data
        .as_ref()
        .is_some_and(|cached| {
            can_fallback_to_stale_probe_cache(cached)
                || (is_reusable_probe_cache(cached)
                    && !reuses_cached_probe(stream, cached, store))
        });
    if let Some(hit) = cached_probe(stream, store).await {
        return Ok(hit);
    }
    // What this request may fall back to; a remembered fallback must be one.
    let fallbacks = select_candidates(
        stream,
        probe_pool,
        auto_next_stream,
        max_retries,
        restrict_resolution,
        port,
    );
    if let Some(hit) = remembered_fallback(stream, &fallbacks, db, store).await {
        return Ok(hit);
    }
    // One probe per stream at a time. The item page's prefetch probes what
    // Play will, and clients send PlaybackInfo more than once, so a request
    // that finds a probe running waits for it and reuses its result.
    let _probing = PROBE_LOCKS
        .lock(stream.id)
        .await;
    if let Some(saved) = db::Media::get_by_id(db, &stream.id)
        .await
        .ok()
        .flatten()
        .filter(|saved| saved.probe_data != stream.probe_data)
    {
        let reloaded = db::Media {
            probe_data: saved.probe_data,
            ..stream.clone()
        };
        if let Some(hit) = cached_probe(&reloaded, store).await {
            return Ok(hit);
        }
    }
    if let Some(hit) = remembered_fallback(stream, &fallbacks, db, store).await {
        return Ok(hit);
    }
    // Dropping a spawn_blocking handle does not stop its child process.
    let cancel = CancellationToken::new();
    let guard = cancel
        .clone()
        .drop_guard();
    let result = probe_with_fallback(
        stream.clone(),
        url_opt,
        mode,
        timeouts,
        auto_next_stream,
        max_retries,
        probe_pool,
        restrict_resolution,
        port,
        db,
        Some(store),
        move |url, headers, timeout| {
            probe_media_cancellable(&url, headers.as_deref(), Some(timeout), &cancel)
        },
    )
    .await;
    drop(guard);

    if let Ok((probed, effective)) = &result
        && effective
            .stream_info
            .as_ref()
            .is_some_and(|si| si.is_other_file(probed.size))
    {
        info!(
            id = %effective.id,
            listed_size = ?effective.stream_info.as_ref().and_then(|si| si.size),
            probed_size = ?probed.size,
            "probed file is not the listed release"
        );
        store.save(mismatched_probe_key(effective), (), MISMATCHED_PROBE_TTL);
    }
    match result {
        Ok((info, effective)) => Ok((info, effective, ProbeOutcome::Probed)),
        Err(error) if can_fallback_to_stale => {
            warn!(
                id = %stream.id,
                error = ?error,
                "probe refresh failed, falling back to stale cached metadata"
            );
            let mut info = api::MediaSourceInfo::from(stream.clone());
            apply_video_bitrate_fallback(&mut info.media_streams, info.bitrate);
            Ok((info, stream.clone(), ProbeOutcome::Cached))
        }
        Err(error) => Err(error),
    }
}

fn select_candidates(
    primary: &db::Media,
    probe_pool: &[db::Media],
    auto_next_stream: bool,
    max_retries: usize,
    restrict_resolution: bool,
    port: u16,
) -> Vec<(db::Media, String)> {
    if !auto_next_stream {
        return vec![];
    }
    let is_p2p = |m: &db::Media| {
        m.stream_info
            .as_ref()
            .map_or(false, |si| si.is_p2p())
    };
    let pri_p2p = is_p2p(primary);
    let pri_res = primary
        .stream_info
        .as_ref()
        .and_then(|si| si.resolution_tag());
    let (mut same, mut other): (VecDeque<_>, VecDeque<_>) = probe_pool
        .iter()
        .filter(|c| {
            c.id != primary.id
                && (!restrict_resolution
                    || c.stream_info
                        .as_ref()
                        .and_then(|si| si.resolution_tag())
                        == pri_res)
        })
        .partition(|c| is_p2p(c) == pri_p2p);
    // For auto-play, releases of the other kind take turns with those of the
    // primary's kind: a web host that is down or refuses the link (403, 5xx,
    // a placeholder playlist) would otherwise end playback while torrents of
    // the same release sit below it, and the reverse for a dead swarm.
    // `probe_with_fallback` runs the two kinds side by side, so each kind
    // gets the configured retry cap of its own: with one shared cap, a few
    // web links that answer 403 at once used it up before a single healthy
    // torrent got a turn. A stream group's cascade (restrict_resolution=false)
    // tries every release of the primary's kind and none of the other:
    // running both would let a later group's release win over the group the
    // user's order put first.
    if restrict_resolution {
        same.truncate(max_retries);
        other.truncate(max_retries);
    } else {
        other.clear();
    }
    let mut same_turn = false;
    std::iter::from_fn(|| {
        same_turn = !same_turn;
        match same_turn {
            true => same
                .pop_front()
                .or_else(|| other.pop_front()),
            false => other
                .pop_front()
                .or_else(|| same.pop_front()),
        }
    })
    .filter_map(|c| {
        let url = c
            .stream_info
            .as_ref()?
            .descriptor
            .server_input(c.id, port);
        Some((c.clone(), url))
    })
    .collect()
}

/// Whether ffprobe refused the stream because it is an HLS master playlist
/// with `#EXT-X-START` before its variants. RFC 8216 allows that tag in both
/// playlist types, but ffmpeg 8.1 and 9.0 count it as a media playlist tag
/// and then reject the variants as "Master Playlist tag found in a Media
/// Playlist". Players open such playlists fine, so a live stream like this is
/// handed to the client (`ProbeOrigin::Passthrough`).
///
/// Fixed upstream in ffmpeg 9.1:
/// https://github.com/FFmpeg/FFmpeg/commit/8191fa0b8c
/// Remove this, and the passthrough it enables, once the bundled
/// jellyfin-ffmpeg includes that commit.
pub(crate) fn is_rejected_master_playlist(error: &axum_anyhow::ApiError) -> bool {
    error
        .error()
        .is_some_and(|error| {
            error
                .chain()
                .any(|cause| {
                    cause
                        .to_string()
                        .contains("Master Playlist tag found in a Media Playlist")
                })
        })
}

/// Probe a stream URL, retrying with the next matching candidate on failure.
///
/// Returns a 500 error if all candidates fail to probe.
/// Whether a probe found something a player can actually start on.
///
/// ffprobe exits 0 for an HLS playlist whose segments are gone or placeholders
/// (it reports only data or subtitle streams, or none at all), so an empty probe
/// must fail like any other — otherwise the next source is never tried.
fn has_playable_stream(probed: &api::MediaSourceInfo) -> bool {
    probed
        .video_stream()
        .is_some()
        || probed
            .audio_stream()
            .is_some()
}

/// How long a P2P probe runs alone before the next candidate starts next to
/// it (see `probe_with_fallback`). A healthy swarm answers a probe in about
/// 2-8 s; a slow one takes 25 s or more, or never answers.
const P2P_PROBE_HEDGE: std::time::Duration = if cfg!(test) {
    std::time::Duration::from_millis(500)
} else {
    std::time::Duration::from_secs(4)
};

async fn probe_with_fallback<F>(
    primary: db::Media,
    primary_url: Option<String>,
    mode: ProbeMode,
    timeouts: ProbeTimeouts,
    auto_next_stream: bool,
    max_retries: usize,
    probe_pool: &[db::Media],
    restrict_resolution: bool,
    port: u16,
    db: &sqlx::SqlitePool,
    // Where to remember the release that stood in for a failed primary.
    remember: Option<&remux_utils::Store>,
    probe_fn: F,
) -> axum_anyhow::ApiResult<(api::MediaSourceInfo, db::Media)>
where
    F: Fn(
            String,
            Option<String>,
            std::time::Duration,
        )
            -> anyhow::Result<(api::MediaSourceInfo, remux_sdks::remux::MediaSegments)>
        + Clone
        + Send
        + 'static,
{
    let candidates = select_candidates(
        &primary,
        probe_pool,
        auto_next_stream,
        max_retries,
        restrict_resolution,
        port,
    );

    let is_p2p = |m: &db::Media| {
        m.stream_info
            .as_ref()
            .is_some_and(|si| si.is_p2p())
    };
    let primary_p2p = is_p2p(&primary);
    // Two lanes. A torrent's probe is slow when its swarm is, and waiting
    // out the whole timeout before the next release starts costs that
    // timeout on every slow swarm, so torrents start one after another
    // `P2P_PROBE_HEDGE` apart while none has answered, and the first to
    // probe well wins. Other sources go one at a time: a debrid or IPTV
    // account may limit concurrent connections. The lane the primary is not
    // in opens `P2P_PROBE_HEDGE` after the primary started, or as soon as
    // nothing else is probing.
    let (mut p2p_lane, mut other_lane): (VecDeque<_>, VecDeque<_>) =
        std::iter::once((primary.clone(), primary_url))
            .chain(
                candidates
                    .into_iter()
                    .map(|(m, u)| (m, Some(u))),
            )
            .filter_map(|(stream, url)| match url {
                Some(url) => Some((stream, url)),
                None => {
                    warn!(id = %stream.id, "skipping stream with no URL");
                    None
                }
            })
            .partition(|(stream, _)| is_p2p(stream));
    let total_available = probe_pool.len();
    let mut attempts = 0usize;
    // Why the requested stream itself failed, kept as the cause of the
    // final error (see `is_rejected_master_playlist`).
    let mut primary_error: Option<anyhow::Error> = None;
    let mut running = futures::stream::FuturesUnordered::new();
    let started = tokio::time::Instant::now();
    let other_lane_opens = started + P2P_PROBE_HEDGE;
    let mut next_p2p_start = if primary_p2p {
        started
    } else {
        other_lane_opens
    };
    let mut others_running = 0usize;
    // The primary finished without being returned: it failed.
    let mut primary_failed = false;

    loop {
        let now = tokio::time::Instant::now();
        let idle = running.is_empty();
        let other_waiting = others_running == 0 && !other_lane.is_empty();
        let other_ready =
            other_waiting && (idle || !primary_p2p || now >= other_lane_opens);
        let p2p_ready = !p2p_lane.is_empty() && (idle || now >= next_p2p_start);
        // The primary's own lane goes first when both could start.
        let next = if p2p_ready && (primary_p2p || !other_ready) {
            next_p2p_start = now + P2P_PROBE_HEDGE;
            p2p_lane.pop_front()
        } else if other_ready {
            other_lane.pop_front()
        } else {
            None
        };
        if let Some((stream, url)) = next {
            attempts += 1;
            if !is_p2p(&stream) {
                others_running += 1;
            }
            if stream.id != primary.id {
                info!(
                    failed_id = %primary.id,
                    next_id = %stream.id,
                    next_url = %redact_url(&url),
                    hedged = !idle,
                    "probe failed, trying next matching stream"
                );
            }
            // Headers belong to the stream being probed, not to the one that
            // started the cascade: a fallback candidate may need different ones.
            let headers = mode.headers(&stream, &url, port);
            let f = probe_fn.clone();
            let url2 = url.clone();
            let timeout = std::time::Duration::from_secs(timeouts.of(&stream));
            running.push(async move {
                let result = tokio::time::timeout(
                    timeout,
                    tokio::task::spawn_blocking(move || f(url2, headers, timeout)),
                )
                .await;
                (stream, url, result)
            });
            continue;
        }
        if idle {
            break;
        }
        let wake = [
            (other_waiting && !other_ready).then_some(other_lane_opens),
            (!p2p_lane.is_empty() && !p2p_ready).then_some(next_p2p_start),
        ]
        .into_iter()
        .flatten()
        .min();

        let finished = match wake {
            Some(wake) => {
                tokio::select! {
                    finished = futures::StreamExt::next(&mut running) => finished,
                    _ = tokio::time::sleep_until(wake) => continue,
                }
            }
            None => futures::StreamExt::next(&mut running).await,
        };
        let Some((stream, url, probe_result)) = finished else {
            continue;
        };
        if !is_p2p(&stream) {
            others_running -= 1;
        }
        let is_retry = stream.id != primary.id;
        // Every outcome but success returns below.
        primary_failed |= !is_retry;

        match probe_result {
            Ok(Ok(Ok((mut probed, segments)))) => {
                // Reject streams whose probed duration is suspiciously short
                // relative to the known metadata runtime (or absolutely < 3 min
                // when unknown) — these are typically error/copyright-strike
                // placeholder videos, not real content. Skip for audio-only
                // streams since short songs are legitimate, and for trailers,
                // which are short by nature.
                if stream.kind != db::MediaKind::Trailer
                    && probed
                        .video_stream()
                        .is_some()
                    && let Some(probed_ticks) = probed.run_time_ticks
                {
                    let max_threshold = 5_i64
                        .to_ticks(TickUnit::Minutes)
                        .unwrap_or(0);
                    let threshold_ticks = match stream.runtime {
                        Some(known_secs) => known_secs
                            .to_ticks(TickUnit::Seconds)
                            .map(|t| (t / 2).min(max_threshold))
                            .unwrap_or(max_threshold),
                        None => 3_i64
                            .to_ticks(TickUnit::Minutes)
                            .unwrap_or(0),
                    };
                    if probed_ticks < threshold_ticks {
                        warn!(
                            id = %stream.id,
                            url = %redact_url(&url),
                            probed_ticks,
                            threshold_ticks,
                            known_runtime_secs = ?stream.runtime,
                            "stream is suspiciously short, treating as probe failure"
                        );
                        continue;
                    }
                }

                if !has_playable_stream(&probed) {
                    // ffprobe exits 0 for a playlist whose segments are gone or
                    // placeholders, reporting no audio or video stream. Treating
                    // that as success hands playback an empty source and skips
                    // the fallback that could actually play.
                    warn!(
                        id = %stream.id,
                        "probe returned no audio or video stream, trying the next source"
                    );
                    if !is_retry {
                        primary_error =
                            Some(anyhow!("probe returned no audio or video stream"));
                    }
                    continue;
                }
                if !segments.is_empty() {
                    probed.segments = Some(segments);
                }
                if let Err(e) =
                    db::Media::save_probe_data(db, &stream.id, &probed).await
                {
                    warn!(id = %stream.id, error = %e, "failed to save probe data");
                }
                if is_retry {
                    info!(
                        fallback_url = %redact_url(&url),
                        attempt = attempts,
                        "probe succeeded on fallback stream"
                    );
                    // Only a primary that failed; one still probing when a
                    // hedged release won may well play.
                    if primary_failed && let Some(store) = remember {
                        store.save(
                            probe_fallback_key(primary.id),
                            stream.id,
                            PROBE_FALLBACK_TTL,
                        );
                    }
                }
                // Returning drops the cascade guard and stops losing probes.
                return Ok((probed, stream));
            }
            Ok(Ok(Err(e))) => {
                warn!(url = %redact_url(&url), error = %e, "probe failed");
                if !is_retry {
                    primary_error = Some(e);
                }
            }
            Ok(Err(e)) => {
                warn!(url = %redact_url(&url), error = %e, "probe task panicked");
            }
            Err(_) => {
                warn!(url = %redact_url(&url), timeout = timeouts.of(&stream), "probe timed out");
            }
        }
    }

    let failed = format!(
        "all probe attempts failed for '{}' (tried {attempts} of {total_available} streams)",
        primary.full_title()
    );
    Err(match primary_error {
        Some(error) => error.context(failed),
        None => anyhow!(failed),
    })
    .context_internal("stream probe failed — no usable streams found")
}

#[cfg(test)]
mod probe_tests {
    use super::*;

    /// Titles from live releases: only a chapter whose whole title names a
    /// segment marks one, and saved credits in a film's first half or a
    /// commercial (Toy Story's scene of that name) never reach a client.
    #[test]
    fn chapter_titles_mark_segments_only_by_name() {
        use MediaSegmentType as T;
        for (title, expected) in [
            ("End Credits", Some(T::Outro)),
            ("Credits", Some(T::Outro)),
            ("Opening Credits", Some(T::Intro)),
            ("Chapter 02 - Opening", Some(T::Intro)),
            ("Previously on The Pitt", Some(T::Recap)),
            ("Preview", Some(T::Preview)),
            ("Credits Starting", Some(T::Outro)),
            ("Credits and Forward", None),
            ("The Buzz Lightyear Commercial", None),
            ("Introducing Buzz", None),
            ("Main Titles", None),
        ] {
            assert_eq!(chapter_title_to_type(title), expected, "{title}");
        }

        let seg = |start: i64, end: i64| {
            Some(Segment {
                start_ticks: start * 10_000_000,
                end_ticks: end * 10_000_000,
            })
        };
        let runtime = Some(4885 * 10_000_000);
        let saved = MediaSegments {
            outro: seg(122, 240),
            commercial: seg(2786, 2840),
            intro: seg(0, 90),
            ..Default::default()
        };
        assert_eq!(
            plausible_chapter_segments(saved, runtime),
            MediaSegments {
                intro: seg(0, 90),
                ..Default::default()
            }
        );
        let end_credits = MediaSegments {
            outro: seg(4700, 4885),
            ..Default::default()
        };
        assert_eq!(
            plausible_chapter_segments(end_credits.clone(), runtime),
            end_credits
        );
    }

    /// The Pitt S01E03 (MAX WEB-DL) marks points: its credits start at
    /// "Credits Starting", and "End Credits" is the last 25 ms. That tail was
    /// served as the episode's credits.
    #[test]
    fn marker_chapters_give_the_credits_their_full_length() {
        let chapter = |start: &str, end: &str, title: &str| FfprobeChapter {
            start_time: start.into(),
            end_time: end.into(),
            tags: HashMap::from([("title".to_string(), title.to_string())]),
        };
        let segments = chapters_to_segments(&[
            chapter("0.000000", "0.041000", "Start"),
            chapter("0.041000", "9.802000", "Intro"),
            chapter("9.802000", "2918.749000", "Intro End"),
            chapter("2918.749000", "3008.839000", "Credits Starting"),
            chapter("3008.839000", "3008.864000", "End Credits"),
        ]);
        let outro = segments
            .outro
            .clone()
            .expect("credits");
        assert_eq!(
            (outro.start_ticks, outro.end_ticks),
            (29_187_490_000, 30_088_390_000)
        );

        // What d93a8acd saved for it: the tail alone is no segment.
        let saved = MediaSegments {
            whole_titles: true,
            outro: Some(Segment {
                start_ticks: 30_088_390_000,
                end_ticks: 30_088_640_000,
            }),
            ..Default::default()
        };
        assert_eq!(
            plausible_chapter_segments(saved.clone(), Some(30_600_000_000)).outro,
            None
        );
        // ...and the release reads its chapters again on its next play.
        let cached = api::MediaSourceInfo {
            segments: Some(saved),
            ..Default::default()
        };
        assert!(cached.needs_reprobe());
        let fixed = api::MediaSourceInfo {
            segments: Some(segments),
            ..Default::default()
        };
        assert!(!fixed.needs_reprobe());
    }

    #[test]
    fn only_ffmpegs_master_playlist_rejection_counts() {
        let api_error = |error: anyhow::Error| -> axum_anyhow::ApiError {
            Err::<(), _>(error)
                .context_internal("stream probe failed — no usable streams found")
                .unwrap_err()
        };
        let rejected = anyhow!(
            "ffprobe failed for https://content.uplynk.com/…: [hls @ 0x1] Master Playlist tag found in a Media Playlist"
        )
        .context("all probe attempts failed for 'ABC' (tried 1 of 1 streams)");
        assert!(is_rejected_master_playlist(&api_error(rejected)));
        let unreachable = anyhow!(
            "ffprobe failed for https://live.example/…: Failed to resolve hostname live.example"
        )
        .context("all probe attempts failed for 'ABC' (tried 1 of 1 streams)");
        assert!(!is_rejected_master_playlist(&api_error(unreachable)));
    }

    #[test]
    fn a_probe_without_audio_or_video_is_not_playable() {
        let mut probed = api::MediaSourceInfo::default();
        assert!(!has_playable_stream(&probed));
        // A playlist of placeholders still reports its data stream.
        probed.media_streams = vec![api::MediaStream {
            type_: api::MediaStreamType::Data,
            ..Default::default()
        }];
        assert!(!has_playable_stream(&probed));
        probed.media_streams = vec![api::MediaStream {
            type_: api::MediaStreamType::Audio,
            ..Default::default()
        }];
        assert!(has_playable_stream(&probed));
    }

    #[test]
    fn media_stream_always_reports_its_required_fields() {
        // Jellyfin 12 clients (SDK 1.9) fail to decode a MediaStream without them.
        let value = serde_json::to_value(api::MediaStream::default()).unwrap();
        for field in ["IsOriginal", "IsDefault"] {
            assert_eq!(
                value.get(field),
                Some(&serde_json::Value::Bool(false)),
                "{field}"
            );
        }
        assert_eq!(value.get("Type"), Some(&serde_json::json!("Audio")));
        // A stored stream saved without a type reads back as data.
        let stored: api::MediaStream = serde_json::from_str(r#"{"Index":2}"#).unwrap();
        assert_eq!(stored.type_, api::MediaStreamType::Data);
    }

    #[test]
    fn ffprobe_original_disposition_is_read() {
        let disposition: FfprobeDisposition =
            serde_json::from_str(r#"{"default":0,"original":1}"#).unwrap();
        assert_eq!(disposition.original, 1);
        let missing: FfprobeDisposition = serde_json::from_str("{}").unwrap();
        assert_eq!(missing.original, 0);
    }

    #[test]
    fn stream_bit_depth_treats_zero_as_unknown() {
        let stream =
            |bit_depth, pixel_format: Option<&str>| remux_sdks::remux::MediaStream {
                bit_depth,
                pixel_format: pixel_format.map(Into::into),
                ..Default::default()
            };
        assert_eq!(
            stream_bit_depth(&stream(Some(0), Some("yuv420p10le"))),
            Some(10)
        );
        assert_eq!(
            stream_bit_depth(&stream(Some(8), Some("yuv420p10le"))),
            Some(8)
        );
        assert_eq!(stream_bit_depth(&stream(None, Some("yuv420p"))), Some(8));
        assert_eq!(stream_bit_depth(&stream(Some(0), None)), None);
    }

    #[test]
    fn bit_depth_from_pix_fmt_known_formats() {
        assert_eq!(bit_depth_from_pix_fmt("yuv420p10le"), Some(10));
        assert_eq!(bit_depth_from_pix_fmt("yuv420p12le"), Some(12));
        assert_eq!(bit_depth_from_pix_fmt("yuv444p16le"), Some(16));
        assert_eq!(bit_depth_from_pix_fmt("yuv420p"), Some(8));
        assert_eq!(bit_depth_from_pix_fmt("yuvj420p"), Some(8));
        assert_eq!(bit_depth_from_pix_fmt(""), None);
    }

    #[test]
    fn display_title_video_names_the_dynamic_range_after_the_codec() {
        let title = |range| {
            display_title_video(&StreamMeta {
                codec: Some("hevc"),
                width: Some(3840),
                height: Some(2160),
                video_range_type: Some(&range),
                ..Default::default()
            })
        };
        assert_eq!(
            title(api::VideoRangeType::Dovi).as_deref(),
            Some("4K HEVC DV")
        );
        assert_eq!(
            title(api::VideoRangeType::DoviWithHdr10).as_deref(),
            Some("4K HEVC DV")
        );
        assert_eq!(
            title(api::VideoRangeType::Hdr10).as_deref(),
            Some("4K HEVC HDR10")
        );
        assert_eq!(
            title(api::VideoRangeType::Hdr10Plus).as_deref(),
            Some("4K HEVC HDR10+")
        );
        assert_eq!(
            title(api::VideoRangeType::Hlg).as_deref(),
            Some("4K HEVC HLG")
        );
        assert_eq!(title(api::VideoRangeType::Sdr).as_deref(), Some("4K HEVC"));
    }

    #[test]
    fn display_title_audio_uses_conventional_layout_name_without_channel_layout() {
        // Matches Jellyfin/ffprobe convention ("Stereo", not "2 ch") when the
        // real channel_layout string isn't available (RemuxDB miss, filename
        // guess) — only the channel count is known.
        let meta = StreamMeta {
            codec: Some("ac3"),
            channels: Some(2),
            ..Default::default()
        };
        assert_eq!(
            display_title_audio(&meta).as_deref(),
            Some("Dolby Digital - Stereo")
        );
    }

    #[test]
    fn display_title_audio_prefers_real_channel_layout_over_derived_label() {
        let meta = StreamMeta {
            codec: Some("ac3"),
            channels: Some(2),
            channel_layout: Some("stereo"),
            ..Default::default()
        };
        assert_eq!(
            display_title_audio(&meta).as_deref(),
            Some("Dolby Digital - Stereo")
        );
    }

    #[test]
    fn display_title_audio_falls_back_to_channel_count_for_unusual_counts() {
        let meta = StreamMeta {
            codec: Some("aac"),
            channels: Some(10),
            ..Default::default()
        };
        assert_eq!(display_title_audio(&meta).as_deref(), Some("AAC - 10 ch"));
    }

    #[test]
    fn is_reusable_probe_cache_accepts_real_probe_with_video() {
        let real = api::MediaSourceInfo {
            media_streams: vec![api::MediaStream {
                type_: api::MediaStreamType::Video,
                ..Default::default()
            }],
            remux: Some(api::MediaSourceRemuxInfo {
                source: Some(api::ProbeOrigin::Ffprobe),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(is_reusable_probe_cache(&real));
    }

    #[test]
    fn a_probe_stored_without_attachments_reads_as_unknown() {
        // RemuxDB records and probes from before attachments were recorded
        // carry no list: that's "never read", not "the file has none".
        let stored: api::MediaSourceInfo =
            serde_json::from_str(r#"{"MediaStreams":[]}"#).unwrap();
        assert_eq!(stored.media_attachments, None);
    }

    #[test]
    fn probe_lists_mkv_attachments() {
        // Needs ffmpeg/ffprobe on PATH; skip where they aren't.
        let ffmpeg = crate::tools::ffmpeg();
        if std::process::Command::new(&ffmpeg)
            .arg("-version")
            .output()
            .is_err()
        {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let font = dir
            .path()
            .join("Gandhi Sans.ttf");
        std::fs::write(&font, b"font bytes").unwrap();
        let mkv = dir
            .path()
            .join("in.mkv");
        let status = std::process::Command::new(&ffmpeg)
            .args([
                "-y", "-v", "error", "-f", "lavfi", "-i", "anullsrc", "-t", "1",
            ])
            .arg("-attach")
            .arg(&font)
            .args(["-metadata:s:t", "mimetype=font/ttf", "-c:a", "pcm_s16le"])
            .arg(&mkv)
            .status()
            .unwrap();
        assert!(status.success());

        let (info, _) = probe_media(
            mkv.to_str()
                .unwrap(),
        )
        .unwrap();
        let attachments = info
            .media_attachments
            .expect("an ffprobe result records its attachments");
        assert_eq!(attachments.len(), 1);
        let a = &attachments[0];
        assert_eq!(a.index, 1);
        assert_eq!(
            a.file_name
                .as_deref(),
            Some("Gandhi Sans.ttf")
        );
        assert_eq!(
            a.mime_type
                .as_deref(),
            Some("font/ttf")
        );
        // Attachments are not media streams.
        assert!(
            info.media_streams
                .iter()
                .all(|s| s.index != 1)
        );
    }

    #[test]
    fn a_subtitle_titled_forced_or_sdh_gets_that_flag_without_it_set() {
        // Needs ffmpeg/ffprobe on PATH; skip where they aren't.
        let ffmpeg = crate::tools::ffmpeg();
        if std::process::Command::new(&ffmpeg)
            .arg("-version")
            .output()
            .is_err()
        {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let srt = dir
            .path()
            .join("sub.srt");
        std::fs::write(&srt, "1\n00:00:00,000 --> 00:00:01,000\nHi\n").unwrap();
        let mkv = dir
            .path()
            .join("in.mkv");
        let status = std::process::Command::new(&ffmpeg)
            .args(["-y", "-v", "error", "-f", "lavfi", "-i", "anullsrc", "-i"])
            .arg(&srt)
            .arg("-i")
            .arg(&srt)
            .arg("-i")
            .arg(&srt)
            .args([
                "-map",
                "0:a",
                "-map",
                "1:s",
                "-map",
                "2:s",
                "-map",
                "3:s",
                "-t",
                "1",
                "-c:a",
                "pcm_s16le",
                "-c:s",
                "srt",
                "-metadata:s:s:0",
                "title=[SRT] ENG Forced",
                "-metadata:s:s:0",
                "language=eng",
                "-metadata:s:s:1",
                "title=[SRT] ENG",
                "-metadata:s:s:1",
                "language=eng",
                "-metadata:s:s:2",
                "title=[SRT] ENG SDH",
                "-metadata:s:s:2",
                "language=eng",
            ])
            .arg(&mkv)
            .status()
            .unwrap();
        assert!(status.success());

        let (info, _) = probe_media(
            mkv.to_str()
                .unwrap(),
        )
        .unwrap();
        let subtitles: Vec<_> = info
            .media_streams
            .iter()
            .filter(|s| s.type_ == api::MediaStreamType::Subtitle)
            .map(|s| {
                (
                    s.is_forced,
                    s.is_hearing_impaired,
                    s.display_title
                        .as_deref(),
                    s.title
                        .as_deref(),
                )
            })
            .collect();
        assert_eq!(
            subtitles,
            [
                (true, false, Some("English - Forced - SRT"), None),
                (false, false, Some("English - SRT"), None),
                (false, true, Some("English - Hearing Impaired - SRT"), None),
            ]
        );
    }

    #[test]
    fn ffprobe_stream_reads_the_dolby_vision_configuration_record() {
        let stream: FfprobeStream = serde_json::from_value(serde_json::json!({
            "index": 0,
            "codec_type": "video",
            "codec_name": "hevc",
            "color_transfer": "smpte2084",
            "color_space": "bt2020nc",
            "color_primaries": "bt2020",
            "side_data_list": [{
                "side_data_type": "DOVI configuration record",
                "dv_version_major": 1,
                "dv_version_minor": 0,
                "dv_profile": 8,
                "dv_level": 6,
                "rpu_present_flag": 1,
                "el_present_flag": 0,
                "bl_present_flag": 1,
                "dv_bl_signal_compatibility_id": 1,
                "dv_md_compression": "none"
            }]
        }))
        .expect("ffprobe stream");
        let dolby_vision = stream
            .dolby_vision()
            .expect("configuration record");
        assert_eq!(dolby_vision.dv_profile, Some(8));
        assert_eq!(dolby_vision.dv_bl_signal_compatibility_id, Some(1));
        assert_eq!(stream.rotation(), None);
    }

    #[test]
    fn ffprobe_stream_deserializes_device_profile_fields() {
        let stream: FfprobeStream = serde_json::from_value(serde_json::json!({
            "index": 0,
            "codec_type": "video",
            "codec_name": "h264",
            "refs": 4,
            "is_avc": "true",
            "nal_length_size": "4",
            "side_data_list": [{
                "side_data_type": "Display Matrix",
                "rotation": -90
            }]
        }))
        .expect("ffprobe stream");
        assert_eq!(stream.refs, Some(4));
        assert_eq!(
            stream
                .is_avc
                .as_ref()
                .and_then(FfprobeBool::value),
            Some(true)
        );
        assert_eq!(
            stream
                .nal_length_size
                .as_deref(),
            Some("4")
        );
        assert_eq!(stream.rotation(), Some(-90));

        let audio: FfprobeStream = serde_json::from_value(serde_json::json!({
            "index": 1,
            "codec_type": "audio",
            "codec_name": "aac",
            "profile": "LC",
            "bits_per_sample": 16
        }))
        .expect("ffprobe audio stream");
        assert_eq!(
            audio
                .profile
                .as_deref(),
            Some("LC")
        );
        assert_eq!(audio.bits_per_sample, Some(16));
    }

    #[test]
    fn is_reusable_probe_cache_accepts_remuxdb_match_with_video() {
        let remuxdb = api::MediaSourceInfo {
            media_streams: vec![api::MediaStream {
                type_: api::MediaStreamType::Video,
                ..Default::default()
            }],
            remux: Some(api::MediaSourceRemuxInfo {
                source: Some(api::ProbeOrigin::RemuxDb),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(is_reusable_probe_cache(&remuxdb));
    }

    #[test]
    fn is_reusable_probe_cache_refreshes_h264_without_usable_ref_frames() {
        for (codec, ref_frames) in [
            ("h264", None),
            ("avc", None),
            ("avc1", None),
            ("H.264", None),
            ("h264", Some(0)),
        ] {
            let incomplete = api::MediaSourceInfo {
                media_streams: vec![api::MediaStream {
                    type_: api::MediaStreamType::Video,
                    codec: Some(codec.to_string()),
                    ref_frames,
                    ..Default::default()
                }],
                remux: Some(api::MediaSourceRemuxInfo {
                    source: Some(api::ProbeOrigin::RemuxDb),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                !is_reusable_probe_cache(&incomplete),
                "codec={codec}, ref_frames={ref_frames:?} must refresh"
            );
        }
    }

    #[test]
    fn failed_refresh_can_fall_back_to_real_but_stale_probe_data() {
        let stale = api::MediaSourceInfo {
            media_streams: vec![api::MediaStream {
                type_: api::MediaStreamType::Video,
                codec: Some("h264".to_string()),
                ..Default::default()
            }],
            remux: Some(api::MediaSourceRemuxInfo {
                source: Some(api::ProbeOrigin::RemuxDb),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(can_fallback_to_stale_probe_cache(&stale));

        let mut guess = stale;
        guess.remux = Some(api::MediaSourceRemuxInfo {
            source: Some(api::ProbeOrigin::FilenameGuess),
            ..Default::default()
        });
        assert!(!can_fallback_to_stale_probe_cache(&guess));

        let local_probe = api::MediaSourceInfo {
            media_streams: vec![api::MediaStream {
                type_: api::MediaStreamType::Video,
                codec: Some("h264".to_string()),
                ..Default::default()
            }],
            remux: Some(api::MediaSourceRemuxInfo {
                source: Some(api::ProbeOrigin::Ffprobe),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!can_fallback_to_stale_probe_cache(&local_probe));
    }

    #[test]
    fn is_reusable_probe_cache_rejects_filename_guess_even_with_video_stream() {
        // The exact bug this predicate exists to prevent: a filename guess
        // that happens to include a "video stream" must never be treated as
        // a completed probe, or a real ffprobe never runs for this source.
        let guess = api::MediaSourceInfo {
            media_streams: vec![api::MediaStream {
                type_: api::MediaStreamType::Video,
                codec: Some("hevc".to_string()),
                ..Default::default()
            }],
            remux: Some(api::MediaSourceRemuxInfo {
                source: Some(api::ProbeOrigin::FilenameGuess),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!is_reusable_probe_cache(&guess));
    }

    #[test]
    fn is_reusable_probe_cache_rejects_no_video_stream() {
        let audio_only = api::MediaSourceInfo {
            media_streams: vec![api::MediaStream {
                type_: api::MediaStreamType::Audio,
                ..Default::default()
            }],
            remux: Some(api::MediaSourceRemuxInfo {
                source: Some(api::ProbeOrigin::Ffprobe),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!is_reusable_probe_cache(&audio_only));
    }
    use crate::stream::{StreamDescriptor, StreamInfo};
    use remux_sdks::remux::{MediaSegments, MediaStream, MediaStreamType};
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    fn http_media(url: &str) -> db::Media {
        db::Media {
            stream_info: Some(StreamInfo {
                descriptor: StreamDescriptor::http(url),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn http_media_with_filename(url: &str, filename: &str) -> db::Media {
        db::Media {
            stream_info: Some(StreamInfo {
                descriptor: StreamDescriptor::http(url),
                filename: Some(filename.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn p2p_media() -> db::Media {
        db::Media {
            stream_info: Some(StreamInfo {
                descriptor: StreamDescriptor::Torrent {
                    info_hash: "abc123".to_string(),
                    file_hint: None,
                    file_idx: None,
                    trackers: vec![],
                },
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn video_probe() -> anyhow::Result<(api::MediaSourceInfo, MediaSegments)> {
        Ok((
            api::MediaSourceInfo {
                media_streams: vec![MediaStream {
                    type_: MediaStreamType::Video,
                    ..Default::default()
                }],
                ..Default::default()
            },
            Default::default(),
        ))
    }

    /// The result ffprobe gives for a playlist whose segments are gone: it
    /// exits 0 with no audio or video stream, and maybe a data stream.
    fn empty_probe() -> anyhow::Result<(api::MediaSourceInfo, MediaSegments)> {
        Ok((
            api::MediaSourceInfo {
                media_streams: vec![MediaStream {
                    type_: MediaStreamType::Data,
                    ..Default::default()
                }],
                ..Default::default()
            },
            Default::default(),
        ))
    }

    fn queued_probe(
        results: Vec<anyhow::Result<(api::MediaSourceInfo, MediaSegments)>>,
    ) -> impl Fn(
        String,
        Option<String>,
        std::time::Duration,
    ) -> anyhow::Result<(api::MediaSourceInfo, MediaSegments)>
    + Clone
    + Send
    + 'static {
        let q = Arc::new(Mutex::new(VecDeque::from(results)));
        move |_url: String, _headers: Option<String>, _timeout: std::time::Duration| {
            q.lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err(anyhow!("no more probe results")))
        }
    }

    async fn test_db() -> sqlx::SqlitePool {
        let db = crate::db::connect("sqlite::memory:", 5_000)
            .await
            .unwrap();
        crate::db::migrate(&db)
            .await
            .unwrap();
        db
    }

    #[test]
    fn no_fallback_when_auto_next_stream_false() {
        let primary = http_media("http://a.example.com");
        let other = http_media("http://b.example.com");
        let result = select_candidates(
            &primary,
            &[primary.clone(), other],
            false,
            3,
            false,
            3000,
        );
        assert!(result.is_empty());
    }

    #[test]
    fn excludes_primary_from_candidates() {
        let primary = http_media("http://a.example.com");
        let other = http_media("http://b.example.com");
        let all = vec![primary.clone(), other];
        let result = select_candidates(&primary, &all, true, 10, false, 3000);
        assert!(
            result
                .iter()
                .all(|(m, _)| m.id != primary.id)
        );
    }

    #[test]
    fn auto_play_falls_back_to_the_other_kind_too() {
        let primary = http_media("http://a.example.com");
        let p2p = p2p_media();
        let other = http_media("http://b.example.com");
        let all = vec![primary.clone(), p2p.clone(), other.clone()];
        let result = select_candidates(&primary, &all, true, 10, true, 3000);
        let ids: Vec<_> = result
            .iter()
            .map(|(m, _)| m.id)
            .collect();
        assert_eq!(ids, vec![other.id, p2p.id]);

        // Each kind has a retry cap of its own: dead web links listed first
        // never use up the turns of the torrents below them.
        let mut all = vec![primary.clone()];
        all.extend((0..3).map(|i| http_media(&format!("http://s{i}.example.com"))));
        let torrents: Vec<_> = (0..3)
            .map(|_| p2p_media())
            .collect();
        all.extend(
            torrents
                .iter()
                .cloned(),
        );
        let result = select_candidates(&primary, &all, true, 2, true, 3000);
        let ids: Vec<_> = result
            .iter()
            .map(|(m, _)| m.id)
            .collect();
        assert_eq!(
            ids,
            vec![all[1].id, torrents[0].id, all[2].id, torrents[1].id]
        );

        // A stream group's cascade keeps to the primary's kind.
        let result = select_candidates(&primary, &all, true, 10, false, 3000);
        let ids: Vec<_> = result
            .iter()
            .map(|(m, _)| m.id)
            .collect();
        assert_eq!(ids, vec![all[1].id, all[2].id, all[3].id]);
    }

    #[test]
    fn resolution_mismatch_excluded_when_restricted() {
        let primary =
            http_media_with_filename("http://a.example.com", "Movie.1080p.BluRay.mkv");
        let other =
            http_media_with_filename("http://b.example.com", "Movie.720p.BluRay.mkv");
        let all = vec![primary.clone(), other];
        let result = select_candidates(&primary, &all, true, 10, true, 3000);
        assert!(result.is_empty());
    }

    #[test]
    fn resolution_mismatch_allowed_in_cascade() {
        let primary =
            http_media_with_filename("http://a.example.com", "Movie.1080p.BluRay.mkv");
        let other =
            http_media_with_filename("http://b.example.com", "Movie.720p.BluRay.mkv");
        let all = vec![primary.clone(), other];
        let result = select_candidates(&primary, &all, true, 10, false, 3000);
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn max_retries_caps_result() {
        let primary = http_media("http://a.example.com");
        let others: Vec<_> = (0..5)
            .map(|i| http_media(&format!("http://s{i}.example.com")))
            .collect();
        let all: Vec<_> = std::iter::once(primary.clone())
            .chain(others)
            .collect();
        let result = select_candidates(&primary, &all, true, 2, true, 3000);
        assert!(result.len() <= 2);
    }

    #[test]
    fn cascade_mode_ignores_retry_cap() {
        let primary = http_media("http://a.example.com");
        let others: Vec<_> = (0..5)
            .map(|i| http_media(&format!("http://s{i}.example.com")))
            .collect();
        let all: Vec<_> = std::iter::once(primary.clone())
            .chain(others)
            .collect();
        let result = select_candidates(&primary, &all, true, 1, false, 3000);
        assert_eq!(result.len(), 5);
    }

    #[tokio::test]
    async fn primary_success() {
        let db = test_db().await;
        let primary = http_media("http://a.example.com");
        let primary_id = primary.id;
        let all = vec![primary.clone()];
        let result = probe_with_fallback(
            primary,
            Some("http://a.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            false,
            0,
            &all,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![video_probe()]),
        )
        .await;
        let (_, effective) = result.unwrap();
        assert_eq!(
            effective.id, primary_id,
            "primary succeeded — effective stream must be the primary"
        );
    }

    /// The headers sent to ffprobe are the probed stream's own. A fallback
    /// candidate can need different ones from the stream that started the
    /// cascade, so the headers are resolved inside the loop, not captured.
    #[tokio::test]
    async fn probe_passes_the_probed_streams_request_headers() {
        let db = test_db().await;
        let mut primary = http_media("http://a.example.com");
        primary
            .stream_info
            .as_mut()
            .unwrap()
            .descriptor = StreamDescriptor::Http {
            url: "http://a.example.com".to_string(),
            request_headers: [("X-Test".to_string(), "1".to_string())].into(),
            response_headers: Default::default(),
        };
        let all = vec![primary.clone()];
        let seen: Arc<Mutex<Option<Option<String>>>> = Arc::new(Mutex::new(None));
        let seen2 = seen.clone();
        let result = probe_with_fallback(
            primary,
            Some("http://a.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            false,
            0,
            &all,
            false,
            3000,
            &db,
            None,
            move |_url, headers, _timeout| {
                *seen2
                    .lock()
                    .unwrap() = Some(headers);
                video_probe()
            },
        )
        .await;
        result.unwrap();
        assert_eq!(
            seen.lock()
                .unwrap()
                .clone(),
            Some(Some("X-Test: 1\r\n".to_string()))
        );
    }

    #[tokio::test]
    async fn only_internal_torrent_prefetches_receive_the_marker() {
        let db = test_db().await;
        let url = "http://a.example.com/video";
        let primary = http_media(url);
        let torrent = p2p_media();
        let proxy = torrent
            .stream_info
            .as_ref()
            .unwrap()
            .descriptor
            .server_input(torrent.id, 3000);
        assert_eq!(ProbeMode::Foreground.headers(&torrent, &proxy, 3000), None);
        assert_eq!(ProbeMode::Prefetch.headers(&torrent, url, 3000), None);
        assert_eq!(ProbeMode::Prefetch.headers(&primary, url, 3000), None);
        assert_eq!(
            ProbeMode::Prefetch
                .headers(&torrent, &proxy, 3000)
                .as_deref(),
            Some("X-Remux-Prefetch: 1\r\n")
        );
        let all = vec![primary.clone(), torrent];
        probe_with_fallback(
            primary,
            Some(url.into()),
            ProbeMode::Prefetch,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            1,
            &all,
            true,
            3000,
            &db,
            None,
            move |input, headers, _| {
                if input == url {
                    return Err(anyhow!("unavailable"));
                }
                assert_eq!(input, proxy);
                assert_eq!(headers.as_deref(), Some("X-Remux-Prefetch: 1\r\n"));
                video_probe()
            },
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn dropping_probe_stream_closes_a_hung_ffprobe_connection() {
        use std::time::Duration;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let url = format!(
            "http://{}/video.mkv",
            listener
                .local_addr()
                .unwrap()
        );
        let db = test_db().await;
        let store = remux_utils::Store::new(16);
        let primary = http_media(&url);
        let mut probe = Box::pin(probe_stream(
            &primary,
            Some(url),
            false,
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            false,
            0,
            &[],
            true,
            3000,
            &db,
            &store,
        ));
        let mut socket = tokio::select! {
            result = &mut probe => {
                let err = result.err().expect("hung probe should not succeed");
                if err.error().is_some_and(|source| source.chain().any(|cause| cause.to_string().contains("Failed to run ffprobe"))) {
                    eprintln!("ffprobe unavailable, skipping");
                    return;
                }
                panic!("probe ended before connecting: {err:?}");
            }
            accepted = listener.accept() => accepted.unwrap().0,
        };
        drop(probe);
        let mut request = Vec::new();
        let closed = tokio::time::timeout(
            Duration::from_secs(3),
            socket.read_to_end(&mut request),
        )
        .await
        .expect("ffprobe kept the socket after cancellation");
        if let Err(err) = closed {
            assert!(matches!(
                err.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
            ));
        }
    }

    #[tokio::test]
    async fn uncached_p2p_source_follows_the_normal_probe_flow() {
        let db = test_db().await;
        let primary = p2p_media();
        let primary_id = primary.id;
        let all = vec![primary.clone()];

        let result = probe_with_fallback(
            primary,
            Some("http://127.0.0.1:3000/stream/torrent".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            false,
            0,
            &all,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![video_probe()]),
        )
        .await;

        let (probed, effective) = result.unwrap();
        assert!(
            probed
                .video_stream()
                .is_some()
        );
        assert_eq!(effective.id, primary_id);
    }

    /// A torrent whose swarm is slow must not hold up the next release for the
    /// whole probe timeout: the next candidate starts alongside it after
    /// `P2P_PROBE_HEDGE`, the first one to probe well plays, and the ones after
    /// it never start.
    #[tokio::test]
    async fn a_slow_p2p_probe_does_not_wait_out_its_timeout() {
        let db = test_db().await;
        let slow = p2p_media();
        let fast = p2p_media();
        let fast_id = fast.id;
        let slow_url = "http://127.0.0.1:3000/stream/slow".to_string();
        let all = vec![slow.clone(), fast, p2p_media()];
        let calls = Arc::new(Mutex::new(Vec::new()));
        let calls2 = calls.clone();
        let started = std::time::Instant::now();

        let result = probe_with_fallback(
            slow,
            Some(slow_url.clone()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            3,
            &all,
            false,
            3000,
            &db,
            None,
            move |url, _headers, _timeout| {
                calls2
                    .lock()
                    .unwrap()
                    .push(started.elapsed());
                if url == slow_url {
                    std::thread::sleep(std::time::Duration::from_secs(3));
                }
                video_probe()
            },
        )
        .await;

        let (_, effective) = result.unwrap();
        assert_eq!(effective.id, fast_id);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "took {:?}",
            started.elapsed()
        );
        let calls = calls
            .lock()
            .unwrap()
            .clone();
        assert_eq!(calls.len(), 2, "probes started at {calls:?}");
        assert!(calls[1] >= P2P_PROBE_HEDGE, "probes started at {calls:?}");
    }

    /// A web link that hangs must not hold up the torrents of the same
    /// release: the first one starts `P2P_PROBE_HEDGE` after it and plays,
    /// while the second web link waits for the first to finish.
    #[tokio::test]
    async fn a_hanging_web_link_falls_back_to_a_torrent() {
        let db = test_db().await;
        let store = remux_utils::Store::new(16);
        let hanging = http_media("http://hanging.example.com");
        let hanging_id = hanging.id;
        let torrent = p2p_media();
        let torrent_id = torrent.id;
        let all = vec![
            hanging.clone(),
            http_media("http://second.example.com"),
            torrent,
        ];
        let calls = Arc::new(Mutex::new(Vec::new()));
        let calls2 = calls.clone();
        let started = std::time::Instant::now();

        let result = probe_with_fallback(
            hanging,
            Some("http://hanging.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            3,
            &all,
            true,
            3000,
            &db,
            Some(&store),
            move |url, _headers, _timeout| {
                calls2
                    .lock()
                    .unwrap()
                    .push((url.clone(), started.elapsed()));
                if url.starts_with("http://hanging") {
                    std::thread::sleep(std::time::Duration::from_secs(3));
                    return Err(anyhow!("Server returned 5XX Server Error reply"));
                }
                video_probe()
            },
        )
        .await;

        let (_, effective) = result.unwrap();
        assert_eq!(effective.id, torrent_id);
        let calls = calls
            .lock()
            .unwrap()
            .clone();
        assert_eq!(calls.len(), 2, "probes started: {calls:?}");
        assert!(
            !calls[1]
                .0
                .starts_with("http://second"),
            "probes started: {calls:?}"
        );
        assert!(calls[1].1 >= P2P_PROBE_HEDGE, "probes started: {calls:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "took {:?}",
            started.elapsed()
        );
        // The web link had not failed yet when the torrent won, so it is
        // not marked as standing in for it.
        assert!(
            store
                .get::<Uuid>(probe_fallback_key(hanging_id))
                .is_none()
        );
    }

    /// A web link that fails at once moves on without waiting for the hedge:
    /// the next web link first, then the torrent.
    #[tokio::test]
    async fn failed_web_links_fall_through_to_a_torrent() {
        let db = test_db().await;
        let store = remux_utils::Store::new(16);
        let first = http_media("http://first.example.com");
        let first_id = first.id;
        let torrent = p2p_media();
        let torrent_id = torrent.id;
        let all = vec![
            first.clone(),
            http_media("http://second.example.com"),
            torrent,
        ];

        let result = probe_with_fallback(
            first,
            Some("http://first.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            3,
            &all,
            true,
            3000,
            &db,
            Some(&store),
            queued_probe(vec![
                Err(anyhow!("Server returned 403 Forbidden")),
                Err(anyhow!("Server returned 404 Not Found")),
                video_probe(),
            ]),
        )
        .await;

        let (_, effective) = result.unwrap();
        assert_eq!(effective.id, torrent_id);
        // The next PlaybackInfo goes straight to the torrent.
        assert_eq!(
            store
                .get::<Uuid>(probe_fallback_key(first_id))
                .map(|id| *id),
            Some(torrent_id)
        );
    }

    /// An empty probe is not a success: a source whose segments are gone would
    /// otherwise be handed to playback, which starts a transcode that produces
    /// no stream instead of trying the next source.
    #[tokio::test]
    async fn a_probe_with_no_streams_falls_back_to_the_next_source() {
        let db = test_db().await;
        let sources = vec![
            http_media("http://dead.example.com"),
            http_media("http://live.example.com"),
        ];
        let primary = sources[0].clone();
        let fallback_id = sources[1].id;
        let result = probe_with_fallback(
            primary,
            Some("http://dead.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            1,
            &sources,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![empty_probe(), video_probe()]),
        )
        .await;
        let (probed, effective) = result.unwrap();
        assert!(
            probed
                .video_stream()
                .is_some()
        );
        assert_eq!(effective.id, fallback_id);
    }

    #[tokio::test]
    async fn primary_fails_fallback_succeeds() {
        let db = test_db().await;
        let primary = http_media("http://a.example.com");
        let fallback = http_media("http://b.example.com");
        let fallback_id = fallback.id;
        let all = vec![primary.clone(), fallback];
        let result = probe_with_fallback(
            primary,
            Some("http://a.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            5,
            &all,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![Err(anyhow!("primary failed")), video_probe()]),
        )
        .await;
        let (_, effective) = result.unwrap();
        assert_eq!(
            effective.id, fallback_id,
            "fallback succeeded — effective stream must be the fallback, not the primary"
        );
    }

    #[tokio::test]
    async fn all_fail_returns_error_with_counts() {
        let db = test_db().await;
        let primary = http_media("http://a.example.com");
        let fallback = http_media("http://b.example.com");
        let all = vec![primary.clone(), fallback];
        let result = probe_with_fallback(
            primary,
            Some("http://a.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            5,
            &all,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![Err(anyhow!("fail")), Err(anyhow!("fail"))]),
        )
        .await;
        let err = format!("{:?}", result.unwrap_err());
        assert!(
            err.contains("tried 2 of 2 streams"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn short_duration_skips_to_next() {
        let db = test_db().await;
        // 1 minute — well below the 3-minute threshold when runtime is unknown
        let short_ticks = 60_i64 * 10_000_000;
        let short_probe = Ok((
            api::MediaSourceInfo {
                run_time_ticks: Some(short_ticks),
                media_streams: vec![MediaStream {
                    type_: MediaStreamType::Video,
                    ..Default::default()
                }],
                ..Default::default()
            },
            MediaSegments::default(),
        ));
        let primary = http_media("http://a.example.com");
        let fallback = http_media("http://b.example.com");
        let fallback_id = fallback.id;
        let all = vec![primary.clone(), fallback];
        let result = probe_with_fallback(
            primary,
            Some("http://a.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            5,
            &all,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![short_probe, video_probe()]),
        )
        .await;
        let (_, effective) = result.unwrap();
        assert_eq!(
            effective.id, fallback_id,
            "short primary skipped — effective stream must be the fallback"
        );
    }

    /// A trailer is short by nature, so its length doesn't mark it as a
    /// placeholder: a 2-minute trailer plays.
    #[tokio::test]
    async fn a_short_trailer_is_not_rejected() {
        let db = test_db().await;
        let short_probe = Ok((
            api::MediaSourceInfo {
                run_time_ticks: Some(120_i64 * 10_000_000),
                media_streams: vec![MediaStream {
                    type_: MediaStreamType::Video,
                    ..Default::default()
                }],
                ..Default::default()
            },
            MediaSegments::default(),
        ));
        let mut trailer = http_media("http://a.example.com");
        trailer.kind = db::MediaKind::Trailer;
        let trailer_id = trailer.id;
        let all = vec![trailer.clone()];
        let (_, effective) = probe_with_fallback(
            trailer,
            Some("http://a.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            5,
            &all,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![short_probe]),
        )
        .await
        .unwrap();
        assert_eq!(effective.id, trailer_id);
    }

    #[tokio::test]
    async fn no_url_stream_not_counted_as_attempt() {
        let db = test_db().await;
        let primary = http_media("http://a.example.com");
        let all = vec![primary.clone()];
        let result = probe_with_fallback(
            primary,
            None, // no URL — will be skipped without incrementing attempts
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            false,
            0,
            &all,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![]),
        )
        .await;
        let err = format!("{:?}", result.unwrap_err());
        assert!(
            err.contains("tried 0 of 1 streams"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn cascade_mode_tries_all_streams() {
        let db = test_db().await;
        let sources: Vec<_> = (0..4)
            .map(|i| http_media(&format!("http://s{i}.example.com")))
            .collect();
        let primary = sources[0].clone();
        let result = probe_with_fallback(
            primary,
            Some("http://s0.example.com".to_string()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            1, // max_retries=1, but restrict_resolution=false → cascade
            &sources,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![
                Err(anyhow!("fail")),
                Err(anyhow!("fail")),
                Err(anyhow!("fail")),
                Err(anyhow!("fail")),
            ]),
        )
        .await;
        let err = format!("{:?}", result.unwrap_err());
        assert!(
            err.contains("tried 4 of 4 streams"),
            "unexpected error: {err}"
        );
    }

    // Regression: items_playbackinfo was building probe_pool = candidate_streams,
    // which is narrowed to 1 item when a specific media_source_id is requested.
    // The fallback pool must be the full filtered list, not the selection.
    #[tokio::test]
    async fn specific_stream_request_falls_back_through_all_streams() {
        let db = test_db().await;
        let primary = http_media("http://a.example.com");
        let other_a = http_media("http://b.example.com");
        let other_b = http_media("http://c.example.com");

        // probe_pool is the full pool (as items_playbackinfo now provides via fallback_streams).
        let probe_pool = vec![primary.clone(), other_a, other_b];

        let result = probe_with_fallback(
            primary,
            Some("http://a.example.com".into()),
            ProbeMode::Foreground,
            ProbeTimeouts { http: 10, p2p: 10 },
            true,
            5,
            &probe_pool,
            false,
            3000,
            &db,
            None,
            queued_probe(vec![
                Err(anyhow!("fail")),
                Err(anyhow!("fail")),
                Err(anyhow!("fail")),
            ]),
        )
        .await;
        let err = format!("{:?}", result.unwrap_err());
        assert!(
            err.contains("tried 3 of 3 streams"),
            "expected all 3 streams tried, got: {err}"
        );
    }

    // Regression coverage for "tried 1 of 1 streams" when media_source_id is
    // a stream UUID: resolver.stream resolves to a Stream child record, not the
    // episode, so all_streams was built from the wrong starting point.

    #[tokio::test]
    async fn stream_root_passes_through_when_media_is_top_level() {
        let db = test_db().await;
        let movie = db::Media {
            kind: db::MediaKind::Movie,
            ..Default::default()
        };
        let id = movie.id;
        let root = resolve_stream_root(&movie, id, &db).await;
        assert_eq!(root.id, id, "Movie kind must pass through unchanged");
    }

    #[tokio::test]
    async fn stream_root_passes_through_for_episode_and_track() {
        let db = test_db().await;
        for kind in [db::MediaKind::Episode, db::MediaKind::Track] {
            let media = db::Media {
                kind: kind.clone(),
                ..Default::default()
            };
            let id = media.id;
            let root = resolve_stream_root(&media, id, &db).await;
            assert_eq!(
                root.id, id,
                "{kind:?} must pass through without a DB lookup"
            );
        }
    }

    /// Build a Movie with the deterministic UUID required by validate().
    fn test_movie(stremio_id: &str, title: &str) -> db::Media {
        let external_ids = db::ExternalIds {
            custom_stremio_id: Some(stremio_id.to_string()),
            ..Default::default()
        };
        let id = crate::common::stable_media_uuid(&db::MediaKind::Movie, stremio_id);
        db::Media {
            id,
            kind: db::MediaKind::Movie,
            title: title.into(),
            external_ids,
            ..Default::default()
        }
    }

    /// A filename guess written for a lower-ranked source must not replace a
    /// real probe saved meanwhile: PlaybackInfo would probe that source again
    /// instead of reusing the result.
    #[tokio::test]
    async fn a_filename_guess_never_replaces_a_saved_probe() {
        let db = test_db().await;
        let movie = test_movie("test:guess:1", "Guess Movie");
        let unprobed = test_movie("test:guess:2", "Unprobed Movie");
        db::Media::insert(&db, &[movie.clone(), unprobed.clone()])
            .await
            .unwrap();
        let (probe, _) = video_probe().unwrap();
        db::Media::save_probe_data(&db, &movie.id, &probe)
            .await
            .unwrap();
        let guess =
            crate::conversions::filename_guess_persist_payload(&api::MediaSourceInfo {
                media_streams: vec![MediaStream {
                    type_: MediaStreamType::Audio,
                    ..Default::default()
                }],
                ..Default::default()
            });
        for id in [movie.id, unprobed.id] {
            db::Media::save_probe_guess(&db, &id, &guess)
                .await
                .unwrap();
        }
        let saved = |id| {
            let db = db.clone();
            async move {
                db::Media::get_by_id(&db, &id)
                    .await
                    .unwrap()
                    .unwrap()
                    .probe_data
                    .unwrap()
            }
        };
        assert!(
            !saved(movie.id)
                .await
                .is_filename_guess()
        );
        assert!(
            saved(unprobed.id)
                .await
                .is_filename_guess()
        );
    }

    #[tokio::test]
    async fn stream_root_loads_parent_when_media_is_stream_record() {
        // Reproduces Bug 3: client sends media_source_id = stream_uuid, so
        // resolver returns the Stream child as `media` instead of the Movie.
        let db = test_db().await;
        let movie = test_movie("test:src_root:1", "Test Movie");
        let movie_id = movie.id;
        db::Media::insert(&db, &[movie])
            .await
            .unwrap();

        // Simulate what resolver.stream returns when media_source_id = stream_uuid
        let stream_record = db::Media {
            kind: db::MediaKind::Stream,
            parent_id: Some(movie_id),
            title: "stream child".into(),
            stream_info: Some(StreamInfo {
                descriptor: StreamDescriptor::http("http://s1.example.com"),
                ..Default::default()
            }),
            ..Default::default()
        };

        // `id` in the handler is always the top-level movie UUID from the URL path.
        let root = resolve_stream_root(&stream_record, movie_id, &db).await;
        assert_eq!(
            root.id, movie_id,
            "stream record must resolve to its parent movie, not itself"
        );
        assert!(
            matches!(root.kind, db::MediaKind::Movie),
            "stream_root.kind must be Movie, got {:?}",
            root.kind
        );
        assert_ne!(root.id, stream_record.id);
    }

    #[tokio::test]
    async fn stream_kind_yields_full_sibling_pool() {
        // End-to-end regression: when media_source_id is a stream UUID the
        // fallback pool must contain ALL sibling streams, not just the one
        // that was requested. Before the stream_root fix this returned 1 →
        // "tried 1 of 1 streams" even when the movie had many streams.
        let db = test_db().await;
        let movie = test_movie("test:src_root:2", "Test Movie");
        let movie_id = movie.id;
        db::Media::insert(&db, &[movie])
            .await
            .unwrap();

        let siblings: Vec<db::Media> = (0..3)
            .map(|i| db::Media {
                kind: db::MediaKind::Stream,
                parent_id: Some(movie_id),
                title: format!("Stream {i}"),
                stream_info: Some(StreamInfo {
                    descriptor: StreamDescriptor::http(format!(
                        "http://s{i}.example.com"
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect();
        db::Media::insert(&db, &siblings)
            .await
            .unwrap();

        // Simulate the handler receiving media = siblings[0] (resolver returned stream child)
        let media = siblings[0].clone();
        let mut root = resolve_stream_root(&media, movie_id, &db).await;
        let pool = root
            .streams(&db)
            .await
            .unwrap();

        assert_eq!(
            pool.len(),
            3,
            "all 3 sibling streams must be in the fallback pool; \
             if this is 1 the stream_root fix was reverted and \
             'tried 1 of 1 streams' returns when media_source_id is a stream UUID"
        );
        for sibling in &siblings {
            assert!(
                pool.iter()
                    .any(|s| s.id == sibling.id),
                "stream {} missing from pool",
                sibling.id
            );
        }
    }

    #[test]
    fn probe_of_another_file_is_reused_only_while_marked() {
        let store = remux_utils::Store::new(16);
        let mut stream = http_media("http://a.example.com");
        stream
            .stream_info
            .as_mut()
            .unwrap()
            .size = Some(12_811_223_977);
        let (mut cached, _) = video_probe().unwrap();
        cached.size = Some(8_657_935_338);
        // Not a cache hit: a re-probe may find the listed file, new to RemuxDB.
        assert!(!reuses_cached_probe(&stream, &cached, &store));
        store.save(mismatched_probe_key(&stream), (), MISMATCHED_PROBE_TTL);
        assert!(reuses_cached_probe(&stream, &cached, &store));
    }
}

#[cfg(test)]
mod timeout_tests {
    use super::*;

    #[test]
    fn probe_of_a_hung_source_is_killed_at_the_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://{}/video.mkv",
            listener
                .local_addr()
                .unwrap()
        );
        let started = std::time::Instant::now();
        let result =
            probe_media_with(&url, None, Some(std::time::Duration::from_millis(700)));
        let err = result
            .unwrap_err()
            .to_string();
        if err.contains("Failed to run ffprobe") {
            eprintln!("ffprobe unavailable, skipping");
            return;
        }
        assert!(err.contains("timed out"), "unexpected error: {err}");
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }
}

#[cfg(test)]
mod redact_tests {
    use super::{redact_url, redact_urls_in};

    #[test]
    fn http_urls_lose_credentials_path_and_query() {
        assert_eq!(
            redact_url("https://user:pw@cdn.example:8443/dl/abc123/f.mkv?token=s3cret"),
            "https://cdn.example:8443/…"
        );
        assert_eq!(redact_url("http://host/a.mkv"), "http://host/…");
    }

    #[test]
    fn urls_inside_tool_output_are_redacted() {
        assert_eq!(
            redact_urls_in(
                "Input #0, matroska, from 'http://127.0.0.1:3000/stream/abc?token=s3cret':"
            ),
            "Input #0, matroska, from 'http://127.0.0.1:3000/…':"
        );
        assert_eq!(
            redact_urls_in("-i https://cdn/x.mkv?sig=1 -c:v copy"),
            "-i https://cdn/… -c:v copy"
        );
        assert_eq!(redact_urls_in("http://[bad/s3cret"), "http://…");
    }

    #[test]
    fn filesystem_paths_pass_through() {
        assert_eq!(redact_url("/media/Movies/a.mkv"), "/media/Movies/a.mkv");
    }

    #[test]
    fn failure_error_does_not_contain_the_url() {
        let url = "http://127.0.0.1:1/secret-path/f.mkv?token=s3cret";
        let err =
            super::probe_media_with(url, None, Some(std::time::Duration::from_secs(5)))
                .unwrap_err()
                .to_string();
        assert!(
            !err.contains("s3cret") && !err.contains("secret-path"),
            "{err}"
        );
    }
}
