use anyhow::Result;
use async_trait::async_trait;
use remux_sdks::remux::MediaSegments;
use std::sync::Arc;
use uuid::Uuid;

use super::{
    AddonCapabilities, AddonKind, AddonMetadata, AddonPreset, AddonPresetRegistration,
    MediaKind, ResourceType, SegmentAddon,
};
use crate::{AppContext, db};

pub struct ProbePreset;

impl AddonPreset for ProbePreset {
    fn id(&self) -> &'static str {
        "probe"
    }

    fn metadata(&self) -> AddonMetadata {
        AddonMetadata {
            id: "probe".to_string(),
            display_name: "Probe Segments".to_string(),
            description:
                "Extracts segment markers (intro, outro, chapters) from the media file's probe data. Includes probe data from remuxdb if enabled."
                    .to_string(),
            icon: None,
            supported_resources: vec![AddonMetadata::simple_resource(
                ResourceType::Segment,
            )],
            supported_types: vec![MediaKind::Movie, MediaKind::Episode],
            supported_resources_user: vec![],
            supported_types_user: vec![],
            options: vec![],
        }
    }

    fn from_cfg(
        &self,
        _addon_id: Uuid,
        _cfg: &serde_json::Value,
        _config: &crate::Config,
    ) -> Result<AddonCapabilities> {
        let addon = Arc::new(ProbeAddon {});
        Ok(AddonCapabilities {
            kind: Some(addon.clone()),
            segment: Some(addon),
            ..Default::default()
        })
    }
}

inventory::submit! {
    AddonPresetRegistration(|| Box::new(ProbePreset))
}

pub struct ProbeAddon {}

#[async_trait]
impl AddonKind for ProbeAddon {
    fn id(&self) -> &'static str {
        "probe"
    }
}

#[async_trait]
impl SegmentAddon for ProbeAddon {
    fn supports(&self, media: &db::Media) -> bool {
        matches!(media.kind, db::MediaKind::Episode | db::MediaKind::Movie)
    }

    fn origin(&self) -> remux_sdks::remux::SegmentOrigin {
        remux_sdks::remux::SegmentOrigin::Chapters
    }

    async fn segment_fetch(
        &self,
        media: &db::Media,
        ctx: &AppContext,
        releases: Option<&[db::Media]>,
    ) -> Result<MediaSegments> {
        if let Some(releases) = releases {
            let mut merged = MediaSegments::default();
            for segs in releases
                .iter()
                .filter_map(|release| {
                    // A client may skip these on trust: only markers read
                    // the current way from the listed file itself count.
                    let probe = release
                        .probe_data
                        .as_ref()?;
                    let segments = probe
                        .segments
                        .clone()
                        .filter(|segments| segments.whole_titles)?;
                    let other_file = release
                        .stream_info
                        .as_ref()
                        .is_some_and(|si| si.is_other_file(probe.size));
                    (!other_file).then(|| {
                        crate::playback::probe::plausible_chapter_segments(
                            segments,
                            probe.run_time_ticks,
                        )
                    })
                })
            {
                merged.merge_from(segs);
            }
            return Ok(merged);
        }
        let sources = db::Media::get_by_filter(
            &ctx.db,
            &db::MediaFilter {
                parent_id: Some(media.id),
                kind: Some(vec![db::MediaKind::Stream]),
                ..Default::default()
            },
        )
        .await
        .map(|r| r.records)
        .unwrap_or_default();

        let mut merged = MediaSegments::default();
        for source in sources {
            if let Some(probe) = source.probe_data {
                if let Some(segs) = probe.segments {
                    merged.merge_from(
                        crate::playback::probe::plausible_chapter_segments(
                            segs,
                            probe.run_time_ticks,
                        ),
                    );
                }
            }
        }
        Ok(merged)
    }
}
