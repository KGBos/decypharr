# Changelog

What changed in each Liteflix release of Decypharr, newest first. How to release is in [README.md](README.md).

## 1.2

- A new file that TorBox briefly couldn't find works again within about five minutes. Before, it could stay unreadable for about three hours. (#66)
- Downloads with very long names no longer fail because their folder name is too long. (#66)

## 1.1

- A new download is no longer dropped when TorBox accepts it but doesn't list it yet. Decypharr keeps it and checks again for two minutes. (#64)

## 1.0

The first numbered release. It is what liteflix-server already runs (`v2.7.2-liteflix.20261223195344.ef80d21`) plus:

- A download that TorBox has to fetch from scratch is no longer dropped while TorBox is still checking it. (#60)
- Releases have short numbers, and are made when the number is bumped instead of on every merge. (#61)
