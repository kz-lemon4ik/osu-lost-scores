use std::path::Path;

use anyhow::{Context, Result};
use image::codecs::webp::WebPEncoder;
use image::{ExtendedColorType, ImageFormat};
use osu_api::{Picture, Server, Transport};

use crate::share::render::{ShareImage, images_in};

const WEBP_SIDE: u32 = 16_383;

pub fn webp_of(png: &[u8]) -> Result<Vec<u8>> {
    let pixels = image::load_from_memory_with_format(png, ImageFormat::Png)
        .context("cannot read the picture")?
        .into_rgba8();
    let side = pixels.width().max(pixels.height());
    if side > WEBP_SIDE {
        anyhow::bail!(
            "this picture is too tall to share ({side} px; WebP takes {WEBP_SIDE}): set fewer Plays on pictures"
        );
    }
    let mut webp = Vec::new();
    WebPEncoder::new_lossless(&mut webp)
        .encode(
            pixels.as_raw(),
            pixels.width(),
            pixels.height(),
            ExtendedColorType::Rgba8,
        )
        .context("cannot turn the picture into WebP")?;
    Ok(webp)
}

pub fn share_folder<T: Transport>(
    folder: &Path,
    server: &mut Server<T>,
) -> Vec<(&'static str, Result<Picture, String>)> {
    images_in(folder)
        .into_iter()
        .map(|image| {
            let sent = std::fs::read(&image.path)
                .map_err(|error| format!("cannot read {}: {error}", image.path.display()))
                .and_then(|png| webp_of(&png).map_err(|error| format!("{error:#}")))
                .and_then(|webp| {
                    server
                        .upload_picture(image.kind, &webp)
                        .map_err(|error| error.to_string())
                });
            (image.kind, sent)
        })
        .collect()
}

#[derive(Default)]
pub struct Choices {
    shown: Vec<ShareImage>,
}

impl Choices {
    pub fn replace(&mut self, shown: Vec<ShareImage>) {
        self.shown = shown;
    }

    pub fn all(&self) -> &[ShareImage] {
        &self.shown
    }

    pub fn get(&self, index: usize) -> Option<ShareImage> {
        self.shown.get(index).cloned()
    }
}

pub const LINK_OPENED: &str = "Opened in the browser";

pub struct Summary {
    pub link: String,
    pub message: String,
    pub label: String,
    pub tone: i32,
    pub first_error: String,
}

pub fn pictures_summary(results: &[(&str, Result<Picture, String>)]) -> Summary {
    let shared: Vec<&Picture> = results
        .iter()
        .filter_map(|(_, result)| result.as_ref().ok())
        .collect();
    let message = match (shared.len(), results.len()) {
        (0, _) => "Could not share: see the log".to_owned(),
        (done, total) if done == total => "Link to your pictures copied".to_owned(),
        (done, total) => format!("Shared {done} of {total}: see the log"),
    };
    let (label, tone) = match (shared.len(), results.len()) {
        (0, _) => ("Sharing failed".to_owned(), -1),
        (done, total) if done == total => ("Link copied".to_owned(), 1),
        (done, total) => (format!("Shared {done} of {total}"), -1),
    };
    let first_error = results
        .iter()
        .find_map(|(name, result)| result.as_ref().err().map(|why| format!("{name}: {why}")))
        .unwrap_or_default();
    Summary {
        link: shared
            .first()
            .map(|picture| picture.page.clone())
            .unwrap_or_default(),
        message,
        label,
        tone,
        first_error,
    }
}

pub fn progress_label(done: usize, total: usize) -> String {
    if total == 1 {
        "Uploading\u{2026}".to_owned()
    } else {
        format!("Uploading {done} of {total}")
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    #[test]
    fn a_picture_too_tall_for_webp_says_what_to_change() {
        let mut png = Vec::new();
        image::RgbaImage::new(2, 16_384)
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
            .unwrap();
        let error = super::webp_of(&png).unwrap_err().to_string();
        assert_eq!(
            error,
            "this picture is too tall to share (16384 px; WebP takes 16383): set fewer Plays on pictures"
        );
    }

    use image::{ImageFormat, Rgba, RgbaImage};
    use osu_api::Picture;

    use super::{pictures_summary, progress_label, webp_of};

    const PAGE: &str = "https://osu.scans.moe/pictures/7";

    fn picture(kind: &str) -> Result<Picture, String> {
        Ok(Picture {
            url: format!("https://replays.scans.moe/i/7/{kind}-0123456789ab.webp"),
            page: PAGE.to_owned(),
        })
    }

    #[test]
    fn a_png_becomes_a_lossless_webp_with_the_same_pixels() {
        let mut drawn = RgbaImage::new(3, 2);
        for (index, pixel) in drawn.pixels_mut().enumerate() {
            *pixel = Rgba([index as u8 * 40, 200, 255 - index as u8, 255]);
        }
        let mut png = Vec::new();
        drawn
            .write_to(&mut Cursor::new(&mut png), ImageFormat::Png)
            .unwrap();
        let webp = webp_of(&png).unwrap();
        assert_eq!(&webp[..4], b"RIFF");
        assert_eq!(&webp[8..16], b"WEBPVP8L");
        let back = image::load_from_memory_with_format(&webp, ImageFormat::WebP)
            .unwrap()
            .into_rgba8();
        assert_eq!(back, drawn);
        assert!(webp_of(b"not a png").is_err());
    }

    #[test]
    fn the_page_link_and_the_message_follow_what_was_shared() {
        let failed = || Err("timeout".to_owned());
        let all = pictures_summary(&[
            ("Badge", picture("badge")),
            ("Lost scores", picture("lost")),
            ("Potential Top", picture("potential")),
        ]);
        assert_eq!(all.link, PAGE);
        assert_eq!(all.message, "Link to your pictures copied");
        assert_eq!((all.label.as_str(), all.tone), ("Link copied", 1));
        assert_eq!(all.first_error, "");
        let some = pictures_summary(&[
            ("Badge", picture("badge")),
            ("Lost scores", failed()),
            ("Potential Top", Err("the server is busy".to_owned())),
        ]);
        assert_eq!(some.link, PAGE);
        assert_eq!(some.message, "Shared 1 of 3: see the log");
        assert_eq!((some.label.as_str(), some.tone), ("Shared 1 of 3", -1));
        assert_eq!(some.first_error, "Lost scores: timeout");
        let none = pictures_summary(&[("Badge", failed())]);
        assert_eq!(none.link, "");
        assert_eq!(none.message, "Could not share: see the log");
        assert_eq!((none.label.as_str(), none.tone), ("Sharing failed", -1));
    }

    struct Pictures;

    impl osu_api::Transport for Pictures {
        fn post_form(
            &mut self,
            _: &str,
            _: &[(&str, &str)],
        ) -> Result<osu_api::Response, osu_api::ApiError> {
            unreachable!()
        }
        fn get(&mut self, _: &str, _: &str) -> Result<osu_api::Response, osu_api::ApiError> {
            unreachable!()
        }
        fn post_json(
            &mut self,
            _: &str,
            _: &[u8],
            _: &str,
        ) -> Result<osu_api::Response, osu_api::ApiError> {
            unreachable!()
        }
        fn delete(&mut self, _: &str, _: &str) -> Result<osu_api::Response, osu_api::ApiError> {
            unreachable!()
        }
        fn put(
            &mut self,
            url: &str,
            body: &[u8],
            token: &str,
        ) -> Result<osu_api::Response, osu_api::ApiError> {
            assert!(body.starts_with(b"RIFF"), "{url}");
            assert_eq!(token, "t1");
            let kind = url.rsplit('/').next().unwrap_or_default();
            Ok(osu_api::Response {
                status: if kind == "lost" { 503 } else { 200 },
                retry_after: None,
                body: format!(r#"{{"url":"https://img/{kind}.webp","page":"https://site/7"}}"#)
                    .into_bytes(),
            })
        }
    }

    #[test]
    fn sharing_a_folder_sends_every_picture_as_webp_and_names_the_failures() {
        let folder = tempfile::tempdir().unwrap();
        let mut png = Vec::new();
        RgbaImage::from_pixel(3, 2, Rgba([9, 8, 7, 255]))
            .write_to(&mut Cursor::new(&mut png), ImageFormat::Png)
            .unwrap();
        for file in [
            crate::share::render::BADGE_FILE,
            crate::share::render::LOST_FILE,
        ] {
            std::fs::write(folder.path().join(file), &png).unwrap();
        }
        let mut server = osu_api::Server::new(Pictures, "http://api.scans").with_session("t1");
        let shared = super::share_folder(folder.path(), &mut server);
        assert_eq!(shared.len(), 2);
        assert_eq!(shared[0].0, "badge");
        assert_eq!(shared[0].1.as_ref().unwrap().url, "https://img/badge.webp");
        assert_eq!(shared[1].0, "lost");
        assert!(shared[1].1.is_err());
    }

    #[test]
    fn the_button_counts_the_pictures_while_uploading() {
        assert_eq!(progress_label(1, 3), "Uploading 1 of 3");
        assert_eq!(progress_label(1, 1), "Uploading\u{2026}");
    }
}
