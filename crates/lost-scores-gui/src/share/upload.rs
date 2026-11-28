use anyhow::{Context, Result};
use image::codecs::webp::WebPEncoder;
use image::{ExtendedColorType, ImageFormat};
use osu_api::Picture;

use crate::share::render::ShareImage;

const WEBP_SIDE: u32 = 16_383;

pub fn webp_of(png: &[u8]) -> Result<Vec<u8>> {
    let pixels = image::load_from_memory_with_format(png, ImageFormat::Png)
        .context("cannot read the picture")?
        .into_rgba8();
    let side = pixels.width().max(pixels.height());
    if side > WEBP_SIDE {
        anyhow::bail!(
            "this picture is too tall to share ({side} px; WebP takes {WEBP_SIDE}): set fewer Plays next to the pictures"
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

#[derive(Clone, Copy, Debug)]
pub struct Consent {
    remembered: bool,
}

impl Consent {
    pub fn new(remembered: bool) -> Self {
        Self { remembered }
    }

    pub fn must_ask(&self) -> bool {
        !self.remembered
    }

    pub fn accept(&mut self, dont_ask_again: bool) {
        self.remembered |= dont_ask_again;
    }

    pub fn remembered(&self) -> bool {
        self.remembered
    }
}

#[derive(Default)]
pub struct Choices {
    shown: Vec<ShareImage>,
    pending: Vec<ShareImage>,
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

    pub fn hold_all(&mut self) -> bool {
        self.pending = self.shown.clone();
        !self.pending.is_empty()
    }

    pub fn release(&mut self) -> Vec<ShareImage> {
        std::mem::take(&mut self.pending)
    }
}

pub const LINK_IN_THE_LOG: &str = "Link in the log";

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
        "Uploading...".to_owned()
    } else {
        format!("Uploading {done} of {total}")
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::path::PathBuf;

    #[test]
    fn a_picture_too_tall_for_webp_says_what_to_change() {
        let mut png = Vec::new();
        image::RgbaImage::new(2, 16_384)
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
            .unwrap();
        let error = super::webp_of(&png).unwrap_err().to_string();
        assert_eq!(
            error,
            "this picture is too tall to share (16384 px; WebP takes 16383): set fewer Plays next to the pictures"
        );
    }

    use image::{ImageFormat, Rgba, RgbaImage};
    use osu_api::Picture;

    use super::{Choices, Consent, pictures_summary, progress_label, webp_of};
    use crate::share::render::ShareImage;

    const PAGE: &str = "https://lost.lemon4ik.kz/pictures/7";

    fn picture(kind: &str) -> Result<Picture, String> {
        Ok(Picture {
            url: format!("https://replays.lemon4ik.kz/i/7/{kind}-0123456789ab.webp"),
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
    fn the_first_upload_asks_first() {
        let mut consent = Consent::new(false);
        assert!(consent.must_ask());
        consent.accept(false);
        assert!(consent.must_ask());
        assert!(!consent.remembered());
        consent.accept(true);
        assert!(!consent.must_ask());
        assert!(consent.remembered());
        assert!(!Consent::new(true).must_ask());
    }

    fn image(label: &'static str, kind: &'static str, path: &str) -> ShareImage {
        ShareImage {
            label,
            kind,
            section: "",
            path: PathBuf::from(path),
        }
    }

    #[test]
    fn the_sheet_keeps_every_picture_it_was_shown_with() {
        let mut choices = Choices::default();
        choices.replace(vec![
            image("Badge", "badge", "/a/badge.png"),
            image("Lost Scores", "lost", "/a/lost.png"),
        ]);
        assert!(choices.hold_all());
        choices.replace(vec![image("Lost Scores", "lost", "/b/lost.png")]);
        assert_eq!(
            choices.release(),
            [
                image("Badge", "badge", "/a/badge.png"),
                image("Lost Scores", "lost", "/a/lost.png")
            ]
        );
        assert!(choices.release().is_empty());
        choices.replace(Vec::new());
        assert!(!choices.hold_all());
    }

    #[test]
    fn the_page_link_and_the_message_follow_what_was_shared() {
        let failed = || Err("timeout".to_owned());
        let all = pictures_summary(&[
            ("Badge", picture("badge")),
            ("Lost Scores", picture("lost")),
            ("Potential Top", picture("potential")),
        ]);
        assert_eq!(all.link, PAGE);
        assert_eq!(all.message, "Link to your pictures copied");
        assert_eq!((all.label.as_str(), all.tone), ("Link copied", 1));
        assert_eq!(all.first_error, "");
        let some = pictures_summary(&[
            ("Badge", picture("badge")),
            ("Lost Scores", failed()),
            ("Potential Top", Err("the server is busy".to_owned())),
        ]);
        assert_eq!(some.link, PAGE);
        assert_eq!(some.message, "Shared 1 of 3: see the log");
        assert_eq!((some.label.as_str(), some.tone), ("Shared 1 of 3", -1));
        assert_eq!(some.first_error, "Lost Scores: timeout");
        let none = pictures_summary(&[("Badge", failed())]);
        assert_eq!(none.link, "");
        assert_eq!(none.message, "Could not share: see the log");
        assert_eq!((none.label.as_str(), none.tone), ("Sharing failed", -1));
    }

    #[test]
    fn the_button_counts_the_pictures_while_uploading() {
        assert_eq!(progress_label(1, 3), "Uploading 1 of 3");
        assert_eq!(progress_label(1, 1), "Uploading...");
    }
}
