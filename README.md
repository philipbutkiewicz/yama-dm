# yama-dm

A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.

## Why
There are many different tools like this available, but they fall short in certain use cases and are very opinionated as to what "sensible defaults" mean. So I created this tool to account for my own use cases, in order to get the performance I want given the following conditions:
- Download location half the world away, via terribly unfavorable network transit path
- Output target on a relatively slow/low IOPS mechanical hard drive
- High system memory available
- High network quality available

I've gotten much better download performance with `yama-dm` vs something like `aria2` in my testing conditions. No matter what I tried with `aria2`, I simply couldn't get at least somewhat acceptable speeds.

### Full disclosure
AI tools were used when building this project. If you hate that sort of thing, you should pass up on exploring this repo further. Personally, I don't like using AI tools in commercial projects - but for personal tools, I have no qualms to make use of them. I needed to solve a problem I had, thus `yama-dm` came about with a good amount of help from a clanker.

### About platform tests
I'm primarily a macOS user, but I needed this tool to work on Linux, FreeBSD and Windows as well. I haven't smoke tested builds for those as much as I did the one for macOS. Keep that in mind.

## Build

```sh
cargo install --path .
```

Runs on macOS, Linux, Windows and FreeBSD. For a static Linux binary, run `scripts/build-linux-static.sh` (needs Docker).

On FreeBSD, build with `scripts/cargo-patched.sh build --release`, which applies the fixes in `patches/`.

## Usage

```sh
yama-dm https://example.com/file.iso
yama-dm -d ~/Downloads -j4 -i urls.txt
yama-dm --ftp-ssl ftp://user:password@example.com/file.iso
yama-dm sftp://user@example.com/~/file.iso
yama-dm files.meta4
yama-dm file.torrent
yama-dm "magnet:?xt=urn:btih:..."
```

## Options

| Option | Default | |
|---|---|---|
| `-d`, `--dir` | `.` | Where to save |
| `-o`, `--out` | | File name, for a single URL |
| `-i`, `--input-file` | | File with one URL per line |
| `-s`, `--split` | 8 | Segments per file (1-64) |
| `-x`, `--max-connections-per-server` | 32 | 1-256 |
| `-j`, `--max-concurrent-downloads` | 1 | 1-32 |
| `--memory-buffer-size` | 256MiB | 1MiB-4GiB |
| `--memory-buffer-max-count` | 4 | 1-16 |
| `--file-allocation` | auto | `auto`, `none`, `falloc`, `zeros` |
| `--resume` | true | Continue unfinished files |
| `--overwrite` | false | Replace existing files |
| `--check-certificates` | true | For HTTPS and FTPS |
| `--check-host-key` | true | For SFTP |
| `--private-key` | `~/.ssh/id_*` | SFTP key file |
| `--ftp-ssl` | | TLS on `ftp://` URLs |
| `--follow-metalink` | true | Download what a `.meta4` or `.metalink` lists |
| `--follow-torrent` | true | Download what a `.torrent` describes |
| `--enable-dht` | true | Find torrent peers without a tracker |
| `--no-seed` | | Never upload, not even while downloading |
| `--proxy` | environment | `http://`, `socks5://` or `socks5h://` |
| `--max-tries` | 5 | |
| `--timeout` | 30 | Seconds |
| `-l`, `--log` | | Append a log to this file |
| `-q`, `--quiet` | | Errors only |
| `--no-logo` | | Skip the banner |

`auto` makes a sparse file on SSDs and on APFS, after checking the free space, and preallocates elsewhere. APFS counts whatever the drive, because macOS zero-fills space reserved there at the first write, which stalls a large download. Many USB drives do not say whether they are SSDs.

Torrents upload while downloading and stop when complete. They aren't available with a proxy set.

## License

BSD 3-Clause. See [LICENSE](LICENSE).
