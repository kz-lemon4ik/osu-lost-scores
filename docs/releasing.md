# Releasing

1. Set the version in `[workspace.package]` of `Cargo.toml`, run `cargo build` so that `Cargo.lock` follows, and write `docs/releases/<version>.md`.
2. Commit, push, and wait for a green CI on Linux and Windows.
3. Optional test build: run the Release workflow by hand on main (Actions, Release, "Run workflow", or `gh workflow run release.yml`). It builds the same files with `<version>-test-<commit>` in their names, as the artifacts Linux, Windows and macOS of the run, and creates no release. Run by hand on a tag, it behaves like the tag push.
4. Tag the fork commits the release pins as `osu-scans-<version>` and push those tags: the rosu-pp commit that `crates/osu-scans-core/Cargo.toml` and `crates/losu-pp/Cargo.toml` pin in kz-lemon4ik/rosu-pp, and the rosu-pp-older commit that `crates/losu-pp/Cargo.toml` pins in kz-lemon4ik/rosu-pp-older. A fork branch can be deleted or rewritten; the tag keeps the commit, so the release can always be built from source. Two releases on the same commit simply give it two tags.
5. Push the tag `v<version>`. The Release workflow checks that the tag matches `Cargo.toml`, builds the files and creates a draft release with them, `SHA256SUMS` and the notes file.
6. Check the files of the draft (below), sign it with `scripts/sign-release.sh v<version>`, then publish the draft by hand. The script downloads `SHA256SUMS` of the draft, signs it with the minisign key in `~/.minisign/minisign.key` (it asks for the key's password) and attaches `SHA256SUMS.minisig`. The window installs only releases whose `SHA256SUMS` carries this signature and whose file matches its checksum; an unsigned release is shown to players as a link only.
7. Mirror the published release with `scripts/mirror-release.sh v<version>`. The script downloads the files of the release, checks the signature and the checksums, and uploads them with a `latest.json` manifest to the R2 bucket `lost-scores-releases`, which the Worker serves at `https://osu.scans.moe/dl/`. When GitHub cannot be reached, the window reads the manifest and downloads the update from the mirror; it still installs only files that match the signed `SHA256SUMS`. The script needs `gh`, `minisign`, `python3` and a wrangler login.

The files:

- `osu-scans-<version>-windows-x64.exe`: the window, one portable file. It is linked with the static C runtime, and the workflow fails if it imports the Visual C++ runtime.
- `osu-scans-cli-<version>-windows-x64.zip`: the command line for Windows.
- `osu-scans-<version>-linux-x64.tar.gz`: both programs, `install.sh`, the launcher entry and the icons. Built on Ubuntu 22.04, so it needs glibc 2.35 or newer.
- `osu-scans-<version>-macos-arm64.zip`: osu! Scans.app for Apple Silicon, with an ad-hoc signature only. The workflow runs the tests on macOS first, because CI does not.
- `osu-scans-cli-<version>-macos-arm64.zip`: the command line for macOS.
- `lost-scores-<version>-windows-x64.exe`, `lost-scores-<version>-linux-x64.tar.gz` and `lost-scores-<version>-macos-arm64.zip`: the same programs under the names that 0.7.27 looks for when it updates itself. The archives hold the programs, and the app the folder, under the earlier names; the programs inside are the new ones and look for the new names from then on. The notes of a release do not list these files. The signature keeps the comment `lost-scores v<version>` for the same reason.
- `THIRD-PARTY-LICENSES.txt`: the libraries in the programs and their licenses, written by `scripts/third_party.py` from `Cargo.lock`. It also lies inside every archive and the app; About in the window links to it. The script stops the release when a library carries no license text.

While the repository is private, a macOS minute of GitHub Actions counts ten times, so macOS builds only in this workflow.

## Map table

The window and the command line take map statuses and ranking dates from a table of every ranked, approved, qualified and loved osu!standard map, built by `crates/map-table` from the monthly osu! data dumps on data.ppy.sh, together with the artist and title of each set. The Map table workflow builds it on the 12th of every month and uploads it to the R2 bucket `lost-scores-releases` as `maps/osu-maps-v1.bin`, which the Worker serves at `https://osu.scans.moe/dl/maps/osu-maps-v1.bin`. The number in the name is the table format; a release that changes the format reads a new name, and the workflow keeps uploading the old one until no supported release reads it. The workflow needs the repository secrets `CLOUDFLARE_API_TOKEN`, with edit rights on that bucket, and `CLOUDFLARE_ACCOUNT_ID`.

To build one by hand, unpack `osu_beatmaps.sql` and `osu_beatmapsets.sql` from a `*_performance_osu_random_10000.tar.bz2` dump, run `cargo run --release -p map-table -- osu_beatmaps.sql osu_beatmapsets.sql osu-maps-v1.bin <dump date>` and upload the file with `npx wrangler r2 object put lost-scores-releases/maps/osu-maps-v1.bin --file osu-maps-v1.bin --content-type application/octet-stream --remote`.

## When osu! changes the pp formula

The backend reads once a day which `ppy.osu.Game.Rulesets.Osu` version osu-queue-score-statistics deploys and sends one Telegram alert when it is not the app's formula.

1. Bring the rosu-pp fork up to the new version and compare its pp with the pp osu! shows for a top of real scores: at least 199 of 200 plays within 0.01 pp.
2. Pin the new fork commit in `crates/osu-scans-core/Cargo.toml` and as `rosu-pp-live` in `crates/losu-pp/Cargo.toml`, and set `FORMULA` in `crates/osu-scans-core/src/pp.rs` to the new version.
3. Set `FORMULA` in `src/formula.ts` of the backend to the same version and deploy it, so that the alert stops.
4. Release the app as above.

## macOS check

On a Mac with Apple Silicon, with the zip downloaded from the draft or the test build.

- [ ] The first start of the downloaded app: the wording of the system message and of "Open Anyway" in Privacy & Security, for the README.
- [ ] The Dock shows the lemon, and no second icon appears while the pictures render.
- [ ] Text, icons and pictures stay sharp on the Retina screen and on an external monitor.
- [ ] The folder button picks an osu! folder inside a Wine wrapper or a copied one; a real scan with your own keys.
- [ ] Pictures: a click opens a picture in Preview; Copy image pastes into Telegram and Discord; Copy link.
- [ ] Update from 0.7.27: the app in Applications keeps its old folder name, the window says osu! Scans, and the login, the scans and the settings are there.
- [ ] A cross on an older scan deletes it after the confirmation, and its folder is gone from disk.
- [ ] The command line from its zip in Terminal, after `xattr -d com.apple.quarantine osu-scans`.

## Windows check

On a real Windows 10 or 11 machine with osu!stable, with the exe downloaded from the draft or the test build, not a dev build.

### Start and look
- [ ] SmartScreen and the antivirus on the first start of the downloaded exe: write down the exact wording for the README.
- [ ] The window frame and title bar buttons, snapping, maximizing and restoring. The window draws no buttons of its own.
- [ ] Scale 100%, 125% and 150%, and moving the window between two monitors: the avatar, the icons and the pictures stay sharp.
- [ ] The icon in Explorer, on the taskbar and in Alt+Tab.

### Paths and settings
- [ ] osu! is found automatically in `%LOCALAPPDATA%\osu!` and can be picked in a custom folder.
- [ ] A user folder with non-Latin letters (for example `C:\Users\Пользователь`) and a path with spaces.
- [ ] The keys, the settings, the scans and `maps.json` land in `%APPDATA%\osu-scans`, the downloaded `.osu` files, covers and avatars in `%LOCALAPPDATA%\osu-scans`; Log out removes the keys.
- [ ] The exe started from another folder, and a newer exe started in place of the old one, find the same settings and scans.

### Update from 0.7.27
- [ ] An installed 0.7.27 finds the release, installs it and asks for a restart; the exe keeps its name and place.
- [ ] After the restart the window says osu! Scans, the login and the earlier scans are there, and `%APPDATA%\lost-scores` and `%LOCALAPPDATA%\lost-scores` are now `osu-scans`.
- [ ] The same while another program keeps a file of those folders open, so that Windows cannot rename the folder: the program works from the old folder and moves it at a later start.
- [ ] A shortcut on the desktop and a pinned taskbar icon still start the program.

### Scan and pictures
- [ ] A real scan with your own keys: the progress, the log, and the Potential Top card.
- [ ] The picture renderer is the same exe started in the background: no console window flashes and no busy cursor stays; its warnings reach the log.
- [ ] Six PNGs in the scan folder; the folder icon in the scan list opens Explorer there.
- [ ] Pictures: a click opens a picture in the default viewer; a right click copies it, and it pastes into Discord, Telegram and Paint (check the transparent corners).
- [ ] The agreement to the terms at login, the new scan on the player's page by itself, and Copy link with the six pictures on that page.

### History
- [ ] A cross on an older scan deletes it after the confirmation, and its folder is gone from disk.
- [ ] "Delete older scans" while a PNG of one of them is open in another program: the list must match what is left on disk, and the log names the folder that could not be deleted.

### Clean up
- [ ] Clear cache removes the avatars and covers only.
- [ ] Deleting the exe and the two `osu-scans` folders leaves nothing behind.

## The update key

The window checks the latest release once a day. A newer signed release is downloaded, checked and put in place of the program, which runs it from the next start. Only the release workflow builds copies that update themselves (`OSU_SCANS_OFFICIAL`); a copy built from source only names the new version and opens its page.

`scripts/sign-release.sh` signs only a draft whose tag points at the same commit as the local tag, after it has downloaded every file of the draft and checked that each carries the version of the tag and matches `SHA256SUMS`, with nothing listed that the release lacks. It cannot tell whether the build itself was honest: once the repository is public, add build provenance (GitHub artifact attestations) to the release workflow and check it in the script before signing.

The public key is `PUBLIC_KEY` in `crates/osu-scans-app/src/updates.rs`. The secret key and its password stay with the author and are kept in a second safe place; they never go into the repository or into GitHub secrets. Installed copies check a release with the key built into them. To change the key, release the version with the new `PUBLIC_KEY` still signed with the old key (sign it by hand with `minisign -Sm SHA256SUMS -s <old key>` and the same checks), and sign later releases with the new one. If the secret key is lost, make a new pair with `minisign -G`, put the new public key into `PUBLIC_KEY` and release; copies with the old key then update once by hand.

