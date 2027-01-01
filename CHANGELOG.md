# Changelog

All notable changes to this project are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

Versions below 1.0 can change settings and files between two versions. Every version reads the data of the ones before it. The way back is only safe where nothing new was stored: from 0.18 on, a program refuses data that holds entries it does not know, and older programs delete such entries.

## [0.19.1] - 2027-01-01

### Changed

- Dashboard: a calmer violet on neutral backgrounds.
- The documentation and the messages describe Grauri on its own. Nothing changes for clients.

### Fixed

- With a volume for each pod: in rare cases, a pod that does not lead could show the state before a write that it had just confirmed. Now it answers by itself only once it has that write.
- Dashboard: editors no longer see **Restore** next to a snapshot of all collections. Only administrators may restore it, and the server refused it before too.

## [0.19.0] - 2027-01-01

### Added

- Dashboard: a snapshot can be restored where it is listed. Snapshots of deleted collections stay in the list.
- `GET /deleted/snapshots` lists the snapshots of deleted collections, for keys and users that can read all collections.

### Changed

- The files of the dashboard are sent compressed to browsers that accept it: about 160 KB instead of 515 KB for script and styles.
- Dashboard: fields have a border that is easier to see. On narrow screens, the actions of a user or a snapshot are in a menu.

### Fixed

- With a standby or a group: a write that was acknowledged could be carried out a second time, seconds later, and replace newer values or bring back a deleted point. It happened when the network of the leader was away for a moment and the same instance led again soon after. Requests between the instances now name the leader that they are for.
- Dashboard: a key that is held down no longer confirms a question. Questions before something is deleted begin at Cancel, and their button is red.
- Dashboard: a new temporary password or API key is always in view, also below a long list.
- Dashboard: without a text model, the search asks for the ID of a point. The console shows answers that are not JSON.
- Dashboard: messages about errors stay until they are closed. The menu of a phone shows the current page. After a point is deleted, the keyboard goes on at the next one. An address that cannot be read no longer stops the start.

## [0.18.1] - 2027-01-01

### Added

- A public container image.

### Fixed

- The room of deleted points is given back also while points change without a pause. In 0.18.0, that never came to an end on machines with few processors, and memory grew.
- A pod whose volume hangs just after another pod was started is recognised too. In 0.18.0 it could stay ready with old data.
- On some NFS servers a takeover could fail with "File exists". Files that are there are opened as such now, a new file is recognised as the own one when the server names it only the second time, and errors name the file.

## [0.18.0] - 2026-12-31

Upgrade all pods of an installation before you use what is new, and all cells before the first move of a part.

### Added

- Parts of a divided collection can be moved to another cell while clients write and search.
- A backup that the front makes is one of all cells and shows the same moment everywhere.
- Snapshots of divided collections.
- A restore of everything can bring back users and API keys, with `"accounts": true`.
- The chart can install alert rules (`prometheusRule.enabled`).
- More requests of client libraries work: older recommendations and discovery in batches and groups, `/cluster`, `/telemetry`, `/issues`. A busy server answers 429 and a time limit 408.
- `GET /` and the first line of the log name the commit. The dashboard shows the licences of all packages in the program.

### Changed

- When most points of a large collection are deleted, the search index stays, and searches and writes go on meanwhile. Before, the index could be thrown away and built again.
- Two filter conditions together are a little faster.
- Payload indexes no longer grow with every change, and new points are indexed also while clients search without a pause.

### Fixed

- If the storage of one pod does not answer any more while that of another one does, the pod is not ready until it answers again. Before, it went on showing old data. In a group, such a pod did not answer at all, and if it led, nobody could write.
- In a group, a member that cannot load its data lets another one lead.
- A single pod whose storage failed asks for a restart, and a metric and an alert say so.
- A standby that cannot apply a change loads its data again and never leads before that.
- A new, empty installation no longer makes an empty backup that counts as the latest one.
- Several cheap ways to keep the server busy without a key are closed.
- `strict_mode_config` is refused by name when it is turned on, instead of being ignored.

## 0.16.0 - 2026-12-29

### Changed

- A standby talks to the leader encrypted and knows who answers, also without a certificate of your own.

## 0.15.0 - 2026-12-29

### Added

- Collections can be divided over several installations, called cells.

## 0.14.0 - 2026-12-29

### Added

- High availability with a volume for each pod: three pods agree on every change.
- Sign in to the dashboard with an account of your company, through OpenID Connect.
- Nine kinds of models in the server, also for pictures.

## 0.13.0 - 2026-12-24

### Changed

- Searches are about 5 % faster and need less memory. Large requests are counted and take turns.

## 0.12.3 - 2026-12-24

### Added

- Rules for documents, and restores in steps, in the dashboard.

### Changed

- Files are merged while writes go on, and a small disk no longer fills with old versions of points.

## 0.11.1 - 2026-12-24

### Added

- Checks that prove that a backup can be restored, and restores to a chosen time.
- Keys, users and tokens that see only some documents of a collection.
- Vectors and payloads on disk with short codes in memory.

[0.19.1]: https://github.com/rzvn01/grauri/compare/v0.19.0...v0.19.1
[0.19.0]: https://github.com/rzvn01/grauri/compare/v0.18.1...v0.19.0
[0.18.1]: https://github.com/rzvn01/grauri/compare/v0.18.0...v0.18.1
[0.18.0]: https://github.com/rzvn01/grauri/releases/tag/v0.18.0
