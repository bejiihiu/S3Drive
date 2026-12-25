//! The wizard's screens, captured so `docs/installer-preview.md` and `.html`
//! can be generated instead of drawn by hand.
//!
//! Every frame below comes from the real thing: the wizard runs against a
//! scripted terminal, answers the questions a person would answer, and the
//! terminal keeps what was drawn. Paths under the temp install root are
//! rewritten to `%ProgramData%\S3Drive` afterwards, so the preview reads like a
//! real machine rather than somebody's temp folder.
//!
//! Regenerate the two files with:
//!
//! ```text
//! cmd:         set S3DRIVE_PREVIEW_WRITE=1 && cargo test -p s3drive-installer --lib preview
//! PowerShell:  $env:S3DRIVE_PREVIEW_WRITE=1; cargo test -p s3drive-installer --lib preview
//! ```
//!
//! Without the variable the test only checks that every screen still renders,
//! which is also what keeps this file honest after a wording change.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fmt::Write as _;
use std::sync::Arc;

use crate::console::{Key, Theme};
use crate::install::{Context, InstallRequest, install};
use crate::plan::AutostartMode;
use crate::testkit::{FakeHost, Scripted, context, credentials, sample_plan, temp_layout};
use crate::wizard::{Scenario, Wizard};

/// Where the preview says the install lives, instead of the temp root.
const DEFAULT_ROOT: &str = "C:\\ProgramData\\S3Drive";

/// The headings of the frames, for a failure message when a count drifts.
fn outline(frames: &[String]) -> String {
    frames
        .iter()
        .enumerate()
        .map(|(index, frame)| {
            let text = plain(frame);
            let title = text.lines().nth(2).unwrap_or("");
            format!("{index:02} {title}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// One screen, as the console draws it.
struct Screen {
    /// Heading the docs give it.
    caption: &'static str,
    /// Section it belongs to; the docs start a new chapter when it changes.
    section: &'static str,
    /// The frame itself, escape codes and all.
    frame: String,
}

fn screen(section: &'static str, caption: &'static str, frame: String) -> Screen {
    Screen {
        section,
        caption,
        frame,
    }
}

/// Play the wizard over a scripted terminal and keep every frame it drew. Always
/// interactive: the preview is the cmd window, not the plain fallback.
fn play(ctx: &Context, start: Option<Scenario>, lines: &[&str], keys: &[Key]) -> Vec<String> {
    let mut terminal = Scripted::new(true, lines, keys);
    let mut wizard = Wizard::new(&mut terminal, ctx, false);
    // the frames are meant to be coloured, whatever NO_COLOR says in this shell
    wizard.use_theme(Theme::ansi());
    let _ = wizard.run(start);
    terminal.screens().to_vec()
}

/// Swap the temp install root for the real one.
fn tidy(frames: Vec<String>, root: &str) -> Vec<String> {
    frames
        .into_iter()
        .map(|frame| frame.replace(root, DEFAULT_ROOT))
        .collect()
}

/// A machine with the sample install on it, for the scenarios that need one.
fn installed(
    name: &str,
) -> (
    s3drive_testkit::TestDir,
    crate::Layout,
    Context,
    Arc<FakeHost>,
) {
    let (dir, layout, source) = temp_layout(name);
    let host = Arc::new(FakeHost::new());
    let ctx = context(&layout, &source, &host, false);
    let request = InstallRequest {
        plan: sample_plan(AutostartMode::LogonTask),
        credentials: credentials(),
        replace_existing: true,
    };
    install(&ctx, &request).expect("install the sample machine");
    (dir, layout, ctx, host)
}

fn capture() -> Vec<Screen> {
    let mut screens = Vec::new();
    screens.extend(menu_screens());
    screens.extend(install_screens());
    screens.extend(repair_screens());
    screens.extend(reconfigure_screens());
    screens.extend(uninstall_screens());
    screens
}

fn menu_screens() -> Vec<Screen> {
    let (_dir, layout, source) = temp_layout("preview-menu");
    let host = Arc::new(FakeHost::new());
    let ctx = context(&layout, &source, &host, false);
    // down moves the bar onto Install, 7 is not a choice, escape backs out
    let frames = tidy(
        play(&ctx, None, &[], &[Key::Down, Key::Digit(7), Key::Escape]),
        &layout.data_dir().display().to_string(),
    );
    assert_eq!(frames.len(), 3, "the menu draws {} times", frames.len());
    vec![
        screen(
            "The menu",
            "As it opens — the bar sits on Quit, so a stray Enter changes nothing",
            frames[0].clone(),
        ),
        screen(
            "The menu",
            "Down: the bar moves to Install",
            frames[1].clone(),
        ),
        screen("The menu", "A key that is not a choice", frames[2].clone()),
    ]
}

/// The install flow, with the answers a person would give: the free-text fields
/// come in as lines, the four pick-one fields as keys.
fn install_screens() -> Vec<Screen> {
    let (_dir, layout, source) = temp_layout("preview-install");
    let host = Arc::new(FakeHost::new());
    let ctx = context(&layout, &source, &host, false);
    let cache = format!("{DEFAULT_ROOT}\\cache");
    let lines = [
        "s3.example.com", // refused: no scheme
        "https://account.r2.cloudflarestorage.com",
        "auto",
        "my-bucket",
        "workspace",
        "s",
        cache.as_str(),
        "10GiB",
        "128MiB",
        "2",
        "5",
        "AKIAEXAMPLE",
        "secret-value",
    ];
    // one Enter for each of the four pick-one fields, one for the endpoint
    // check (the default is "continue"), then down+Enter to confirm
    let keys = [
        Key::Enter,
        Key::Enter,
        Key::Enter,
        Key::Enter,
        Key::Enter,
        Key::Down,
        Key::Enter,
    ];
    let frames = tidy(
        play(&ctx, Some(Scenario::Install), &lines, &keys),
        &layout.data_dir().display().to_string(),
    );
    assert_eq!(
        frames.len(),
        23,
        "the install flow draws a different number of frames:\n{}",
        outline(&frames)
    );

    let captions = [
        ("Install 1/14 — Endpoint", 0),
        (
            "Install 1/14 — Endpoint refused: \u{201c}s3.example.com\u{201d} is not a URL",
            1,
        ),
        ("Install 2/14 — Region", 2),
        ("Install 3/14 — Bucket", 3),
        ("Install 4/14 — Prefix", 4),
        ("Install 5/14 — Drive letter", 5),
        ("Install 6/14 — Namespace, one of two", 6),
        ("Install 7/14 — Cache folder", 7),
        ("Install 8/14 — Cache size", 8),
        ("Install 9/14 — Cache mode, one of four", 9),
        ("Install 10/14 — Part size", 10),
        ("Install 11/14 — Uploads at once", 11),
        ("Install 12/14 — Retry attempts", 12),
        ("Install 13/14 — Autostart: what brings the drive back", 13),
        ("Install 14/14 — Telemetry", 14),
        ("Credentials — the access key", 15),
        ("Credentials — the secret, typed with echo off", 16),
        (
            "Checking the endpoint — the probe runs before the document is written",
            17,
        ),
        (
            "The endpoint was not checked — this build carries no probe, so the choice is a \
             read-only volume or a stop",
            18,
        ),
        (
            "Ready to go — the summary, and the one question before the machine is touched",
            19,
        ),
        (
            "Ready to go — the bar moved to \u{201c}Yes, do it\u{201d}",
            20,
        ),
        ("Installing — the work itself", 21),
        ("Installed — the report, one line per step", 22),
    ];
    captions
        .iter()
        .map(|(caption, index)| screen("Install", caption, frames[*index].clone()))
        .collect()
}

fn repair_screens() -> Vec<Screen> {
    let (_dir, layout, ctx, host) = installed("preview-repair");
    // a machine that lost the binary, the config and the logon task
    std::fs::remove_file(layout.binary()).expect("remove the binary");
    std::fs::write(layout.config(), "this is not a configuration\n").expect("break the config");
    *host.task_present.lock().expect("lock") = false;
    let frames = tidy(
        play(&ctx, Some(Scenario::Repair), &[], &[]),
        &layout.data_dir().display().to_string(),
    );
    assert_eq!(
        frames.len(),
        2,
        "repair draws a different number of frames:\n{}",
        outline(&frames)
    );
    vec![
        screen("Repair", "What repair is doing", frames[0].clone()),
        screen(
            "Repair",
            "The report with a step that failed, and two that were put back",
            frames[1].clone(),
        ),
    ]
}

fn reconfigure_screens() -> Vec<Screen> {
    let (_dir, layout, ctx, _) = installed("preview-reconfigure");
    // q on the first question: the prefilled screens plus the way back out
    let frames = tidy(
        play(&ctx, Some(Scenario::Reconfigure), &["q"], &[]),
        &layout.data_dir().display().to_string(),
    );
    assert_eq!(
        frames.len(),
        2,
        "reconfigure draws a different number of frames:\n{}",
        outline(&frames)
    );
    vec![
        screen(
            "Change the configuration",
            "The same questions, prefilled from what is installed",
            frames[0].clone(),
        ),
        screen(
            "Change the configuration",
            "Backing out changes nothing",
            frames[1].clone(),
        ),
    ]
}

fn uninstall_screens() -> Vec<Screen> {
    let (_dir, layout, ctx, _) = installed("preview-uninstall");
    // keep the configuration (down, Enter), keep the cache (Enter), then confirm
    let keys = [Key::Down, Key::Enter, Key::Enter, Key::Down, Key::Enter];
    let frames = tidy(
        play(&ctx, Some(Scenario::Uninstall), &[], &keys),
        &layout.data_dir().display().to_string(),
    );
    assert_eq!(
        frames.len(),
        7,
        "uninstall draws a different number of frames:\n{}",
        outline(&frames)
    );
    vec![
        screen(
            "Uninstall",
            "Keep the configuration file? \u{2014} the bar on \u{201c}No\u{201d}",
            frames[0].clone(),
        ),
        screen(
            "Uninstall",
            "Keep the configuration file? \u{2014} the bar moved to \u{201c}Yes\u{201d}",
            frames[1].clone(),
        ),
        screen(
            "Uninstall",
            "Keep the cached blocks on disk? \u{2014} the bar on \u{201c}Yes\u{201d}",
            frames[2].clone(),
        ),
        screen(
            "Uninstall",
            "What will be removed, and the confirmation",
            frames[3].clone(),
        ),
        screen(
            "Uninstall",
            "The confirmation with the bar on \u{201c}Yes, do it\u{201d}",
            frames[4].clone(),
        ),
        screen(
            "Uninstall",
            "Uninstalling \u{2014} the work itself",
            frames[5].clone(),
        ),
        screen(
            "Uninstall",
            "Uninstalled \u{2014} the report",
            frames[6].clone(),
        ),
    ]
}

// -- output ---------------------------------------------------------------

const INTRO: &str = "\
Every frame below was drawn by the installer itself: the wizard was run against a
scripted console, the answers a person would give were typed in, and each screen
was kept as the console received it. Nothing here is redrawn by hand, and the
best way to see the real thing is still to run `installer`.

To regenerate after a wording change:

```powershell
$env:S3DRIVE_PREVIEW_WRITE=1; cargo test -p s3drive-installer --lib preview
```

Two things the text cannot show: the console is cleared between screens (so you
never see the previous frame underneath), and the highlighted row is reverse
video. In the frames it is the line that starts with `>`. The same page with the
colours is in [installer-preview.html](installer-preview.html).
";

/// Everything between the escape codes, which is what a text fence can hold.
fn plain(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(ch) = chars.next() {
        if ch != '\u{1b}' {
            out.push(ch);
            continue;
        }
        for skipped in chars.by_ref() {
            if skipped == 'm' {
                break;
            }
        }
    }
    out
}

fn markdown(screens: &[Screen]) -> String {
    let mut out = String::new();
    out.push_str("# Installer screen preview\n\n");
    out.push_str(INTRO);
    let mut section = "";
    for screen in screens {
        if screen.section != section {
            section = screen.section;
            let _ = write!(out, "\n## {section}\n");
        }
        let _ = write!(out, "\n### {}\n\n```text\n", screen.caption);
        out.push_str(plain(&screen.frame).trim_end());
        out.push_str("\n```\n");
    }
    out
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// One SGR code to a class name. The theme only ever emits these.
fn class(code: &str) -> &'static str {
    match code {
        "1;36" => "t",
        "2" => "d",
        "7" => "sel",
        "31" => "e",
        "32" => "ok",
        "33" => "w",
        _ => "b",
    }
}

/// The frame as HTML: escape codes turned into spans, text escaped. Runs are
/// flat except the dim hint that already carries a colour, which nests and is
/// closed in the right order by the resets.
fn colourize(text: &str) -> String {
    let mut out = String::with_capacity(text.len() * 2);
    let mut rest = text;
    while let Some(start) = rest.find("\u{1b}[") {
        out.push_str(&escape(&rest[..start]));
        let after = &rest[start + 2..];
        let Some(end) = after.find('m') else {
            out.push_str(&escape(&rest[start..]));
            return out;
        };
        let code = &after[..end];
        rest = &after[end + 1..];
        if code == "0" {
            out.push_str("</span>");
        } else {
            let _ = write!(out, "<span class=\"{}\">", class(code));
        }
    }
    out.push_str(&escape(rest));
    out
}

const STYLE: &str = "\
  html { background: #0c0c0c; }
  body { margin: 0; padding: 32px 24px 64px; color: #c8c8c8;
         font-family: 'Cascadia Mono', Consolas, 'Lucida Console', monospace;
         font-size: 14px; line-height: 1.4; }
  main, header { max-width: 780px; margin: 0 auto; }
  header { margin-bottom: 24px; }
  h1 { margin: 0 0 10px; font-size: 17px; font-weight: 600; color: #e8e8e8; }
  h2 { margin: 40px 0 14px; padding-bottom: 6px; font-size: 13px; font-weight: 600;
       color: #35b8c8; border-bottom: 1px solid #242424; }
  h3 { margin: 22px 0 6px; font-size: 13px; font-weight: 400; color: #909090; }
  p { margin: 0 0 10px; color: #909090; }
  code { color: #c8c8c8; }
  pre { margin: 0; padding: 8px 12px; overflow-x: auto; white-space: pre; }
  figure { margin: 0; }
  .win { border: 1px solid #2a2a2a; background: #0c0c0c; }
  .bar { display: flex; justify-content: space-between; gap: 12px; padding: 3px 8px;
         background: #1c1c1c; border-bottom: 1px solid #2a2a2a;
         font-size: 12px; color: #b8b8b8; }
  .bar span { color: #707070; }
  .t { color: #35b8c8; font-weight: 600; }
  .b { color: #e8e8e8; font-weight: 600; }
  .d { color: #707070; }
  .ok { color: #1aa317; }
  .w { color: #c19c00; }
  .e { color: #e05561; }
  .sel { background: #c8c8c8; color: #0c0c0c; }
";

fn html(screens: &[Screen]) -> String {
    let mut out = String::new();
    out.push_str("<!doctype html>\n<html lang=\"en\">\n<head>\n");
    out.push_str("<meta charset=\"utf-8\">\n");
    out.push_str("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n");
    out.push_str("<title>S3Drive setup — screen preview</title>\n<style>\n");
    out.push_str(STYLE);
    out.push_str("</style>\n</head>\n<body>\n<header>\n<h1>S3Drive setup — screen preview</h1>\n");
    out.push_str(
        "<p>The cmd wizard, one frame per screen, exactly as the installer draws it. \
         Reverse video is the highlighted row; the screen is cleared between frames, \
         so nothing of the previous one stays behind.</p>\n",
    );
    out.push_str(
        "<p>Generated from the real render, not redrawn: \
         <code>$env:S3DRIVE_PREVIEW_WRITE=1; cargo test -p s3drive-installer --lib preview</code></p>\n",
    );
    out.push_str("</header>\n<main>\n");
    let mut section = "";
    for screen in screens {
        if screen.section != section {
            section = screen.section;
            let _ = writeln!(out, "<h2>{section}</h2>");
        }
        let _ = write!(
            out,
            "<figure>\n<h3>{}</h3>\n<div class=\"win\">\n<div class=\"bar\">Command Prompt \
             - installer<span>S3Drive Setup</span></div>\n<pre>",
            escape(screen.caption)
        );
        out.push_str(&colourize(screen.frame.trim_end()));
        out.push_str("</pre>\n</div>\n</figure>\n");
    }
    out.push_str("</main>\n</body>\n</html>\n");
    out
}

fn write_docs(screens: &[Screen]) {
    let docs = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs");
    std::fs::write(docs.join("installer-preview.md"), markdown(screens))
        .expect("write the markdown preview");
    std::fs::write(docs.join("installer-preview.html"), html(screens))
        .expect("write the html preview");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_preview_is_built_from_the_real_screens() {
        let screens = capture();
        assert_eq!(screens.len(), 37, "a screen was added or removed");
        let all: String = screens.iter().map(|screen| plain(&screen.frame)).collect();
        assert!(all.contains("What should setup do?"), "{all}");
        assert!(all.contains("14/14"), "{all}");
        assert!(all.contains("Ready to go"), "{all}");
        assert!(all.contains("Installed"), "{all}");
        // the preview is a document anyone can read: the secret must not be in it
        assert!(!all.contains("secret-value"), "the secret reached a frame");
        // and the access key only as the mask the summary shows
        assert!(
            !all.contains("AKIAEXAMPLE"),
            "the access key reached a frame"
        );
        if std::env::var_os("S3DRIVE_PREVIEW_WRITE").is_some() {
            write_docs(&screens);
        }
    }
}
