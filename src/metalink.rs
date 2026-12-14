// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Metalink files (`.meta4`, RFC 5854, and the older `.metalink`): a list of
//! files, each with mirrors and a checksum.

use roxmltree::{Document, Node};
use url::Url;

use crate::checksum::Checksum;
use crate::naming::clean;

/// One file a metalink describes.
#[derive(Debug)]
pub struct Entry {
    /// May include folders, never leading out of the download folder.
    pub name: String,
    pub size: Option<u64>,
    pub checksum: Option<Checksum>,
    /// Best first.
    pub urls: Vec<Url>,
}

/// Whether a path or URL path names a metalink.
pub fn is_metalink(path: &str) -> bool {
    let path = path.to_ascii_lowercase();
    path.ends_with(".meta4") || path.ends_with(".metalink")
}

fn safe_name(name: &str) -> Option<String> {
    if name.starts_with(['/', '\\']) {
        return None;
    }
    let parts: Option<Vec<String>> =
        name.split(['/', '\\']).filter(|p| !p.is_empty() && *p != ".").map(clean).collect();
    parts.filter(|p| !p.is_empty()).map(|p| p.join("/"))
}

fn named<'a>(node: Node<'a, 'a>, name: &'a str) -> impl Iterator<Item = Node<'a, 'a>> {
    node.descendants().filter(move |n| n.is_element() && n.tag_name().name() == name)
}

fn entry(file: Node) -> Result<Entry, String> {
    let raw = file.attribute("name").unwrap_or("");
    let name = safe_name(raw).ok_or_else(|| format!("unusable file name '{raw}' in the metalink"))?;
    let size = named(file, "size").next().and_then(|n| n.text()?.trim().parse().ok());
    // Hashes of single pieces sit inside <pieces> and are not whole-file ones.
    let checksum = named(file, "hash")
        .filter(|h| h.parent().is_some_and(|p| p.tag_name().name() != "pieces"))
        .filter_map(|h| Checksum::new(h.attribute("type")?, h.text()?))
        .max_by_key(|c| c.kind);
    // Newer files rank by `priority`, lowest first; older by `preference`,
    // highest first.
    let mut ranked: Vec<(i64, Url)> = named(file, "url")
        .filter_map(|u| {
            let url = Url::parse(u.text()?.trim()).ok()?;
            if !matches!(url.scheme(), "http" | "https" | "ftp" | "ftps" | "sftp")
                || u.attribute("type") == Some("bittorrent")
            {
                return None;
            }
            let number = |name| u.attribute(name).and_then(|v| v.parse::<i64>().ok());
            let rank = number("priority").or_else(|| number("preference").map(|p| -p));
            Some((rank.unwrap_or(999_999), url))
        })
        .collect();
    ranked.sort_by_key(|(rank, _)| *rank);
    if ranked.is_empty() {
        return Err(format!("{name}: the metalink has no address yama-dm can use"));
    }
    Ok(Entry { name, size, checksum, urls: ranked.into_iter().map(|(_, u)| u).collect() })
}

/// Every file described, or why it cannot be downloaded.
pub fn parse(xml: &str) -> Result<Vec<Result<Entry, String>>, String> {
    let document = Document::parse(xml).map_err(|e| format!("not a readable metalink: {e}"))?;
    let root = document.root_element();
    if root.tag_name().name() != "metalink" {
        return Err("not a metalink".into());
    }
    let entries: Vec<_> = named(root, "file").map(entry).collect();
    if entries.is_empty() {
        return Err("the metalink lists no files".into());
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranks_mirrors_and_picks_the_strongest_hash() {
        let xml = format!(
            "<metalink><file name=\"a/b\"><size>5</size><hash type=\"md5\">{0}</hash>\
             <hash type=\"sha-256\">{1}</hash><pieces type=\"sha-512\"><hash type=\"sha-512\">{2}</hash></pieces>\
             <url priority=\"2\">http://two/</url><url priority=\"1\">ftp://one/</url>\
             <url>file:///etc/passwd</url></file></metalink>",
            "a".repeat(32),
            "b".repeat(64),
            "c".repeat(128)
        );
        let entry = parse(&xml).unwrap().remove(0).unwrap();
        assert_eq!((entry.name.as_str(), entry.size), ("a/b", Some(5)));
        assert_eq!(entry.checksum.unwrap().kind, crate::checksum::Kind::Sha256);
        let urls: Vec<&str> = entry.urls.iter().map(Url::as_str).collect();
        assert_eq!(urls, ["ftp://one/", "http://two/"]);
    }

    #[test]
    fn refuses_names_that_leave_the_folder() {
        for bad in ["../x", "a/../../x", "/etc/x", "..", ""] {
            assert_eq!(safe_name(bad), None, "{bad}");
        }
        assert_eq!(safe_name("./a//b").as_deref(), Some("a/b"));
    }

    #[test]
    fn rubbish_is_an_error() {
        assert!(parse("<html/>").is_err());
        assert!(parse("<metalink/>").is_err());
        assert!(parse("not xml").is_err());
    }
}
