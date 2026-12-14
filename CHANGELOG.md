# Changelog

## [2.19.1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.19.0...v2.19.1) (2026-12-14)


### Changed

* **deps:** bump airportsdata from 20261126 to 20261207 in /cronjobs/compute_scores ([#525](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/525)) ([7caf644](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/7caf644a1ed32ff2be5243886f6b574f875ab610))
* **deps:** bump the cronjob-python group in /cronjobs/compute_scores with 2 updates ([#524](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/524)) ([199aa99](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/199aa99558351f65d940e63f0d7763a5a20a62a4))
* **deps:** bump the service-python group with 7 updates ([#526](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/526)) ([67a8d01](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/67a8d01801e978d5f176cf4b17196c2e19953ad6))
* **k8s:** update cronjob image to sha-199aa99 ([#530](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/530)) ([83d80ca](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/83d80ca048bddd1ede96364de4792b713ef5dbd5))

## [2.19.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.18.1...v2.19.0) (2026-12-10)


### Added

* **scoring:** make stake-to-fees its own factor of the total ([#514](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/514)) ([da5ee26](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/da5ee2648202fd06b0a74bab98c1e14a0ecf8c37))


### Changed

* **deps:** bump airportsdata from 20261103 to 20261126 in /cronjobs/compute_scores ([#511](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/511)) ([fe1e2d3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/fe1e2d3ba743704fe0285db4c4042026f73b2fd7))
* **deps:** bump pandas from 3.1.1 to 3.1.2 in /cronjobs/compute_scores in the cronjob-python group ([#510](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/510)) ([a5db516](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a5db51620855802d514f0de6f4de04114be99a03))
* **deps:** bump the docker-images group across 2 directories with 1 update ([#509](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/509)) ([8be0ba2](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/8be0ba268996221abc76acd4e59fe19fdd3b955d))
* **deps:** bump the service-python group with 6 updates ([#512](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/512)) ([1ca04e2](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/1ca04e2c5a39b9d93eb538db863923e961d0dac5))
* **k8s:** update cronjob image to sha-da5ee26 ([#523](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/523)) ([4bea1ed](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/4bea1edc5151acd22c96f241c5e78a49720ba65a))


### Documentation

* add REVIEW.md for agents ([#507](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/507)) ([80faf42](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/80faf42911a259b3cdd23c656c5e92ba8a884cbe))

## [2.18.1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.18.0...v2.18.1) (2026-12-02)


### Documentation

* **k8s:** say a startup restore can outlast its probe ([#505](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/505)) ([f9fe5a8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f9fe5a8b32b3ba63c22de8a9535bc5a95238303a))

## [2.18.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.17.1...v2.18.0) (2026-12-01)


### Added

* **health:** say whether the cache file backups are working ([#500](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/500)) ([69aa529](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/69aa529345d95f7f276a13af768e05a3f71c277d))


### Fixed

* **backup:** give up sooner on addresses that don't answer ([#498](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/498)) ([713bbf6](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/713bbf6bb35254804cfd13f75b0815e1ace9faf5))
* **backup:** never upload scores the service could not use ([#497](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/497)) ([51d913d](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/51d913d853fbd7e3c59fc07e845d66244805af7b))
* **backup:** protect a freshness copy that can't be restored ([#499](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/499)) ([9bd532d](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/9bd532dc14826ded4c96c839d641b116472d7e80))


### Changed

* **deps:** bump the actions group with 5 updates ([#502](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/502)) ([57550f6](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/57550f60ceb770f75c2f270efda9826c3690ca60))
* **k8s:** update cronjob image to sha-57550f6 ([#504](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/504)) ([84afd27](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/84afd27c43eb46b2242df510ac5603e5ca3c59de))

## [2.17.1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.17.0...v2.17.1) (2026-11-30)


### Changed

* **deps:** bump complexipy from 8.3.0 to 9.0.0 ([#489](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/489)) ([f28ebbc](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f28ebbcbada8125d05e3db90e02a588fd99d64fa))
* **k8s:** update cronjob image to sha-bfef546 ([#495](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/495)) ([91ba526](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/91ba5264515a9c979aa21e259734ded306e95050))

## [2.17.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.16.2...v2.17.0) (2026-11-27)


### Added

* **backup:** copy cache files to a bucket, restore lost ones ([#486](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/486)) ([92a6e43](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/92a6e438cb2638100821ffcfc8f2a99763ff565e))


### Fixed

* **freshness:** move an unreadable history file aside ([#484](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/484)) ([b8b1d55](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b8b1d550d32963458adb0eedfc2d9ccd375a073b))
* **startup:** stop logs claiming a random selection fallback ([#483](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/483)) ([f9b5cf0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f9b5cf04e661a98c4fe1e0c2e044461d78b00734))


### Changed

* **k8s:** update cronjob image to sha-b0139ed ([#490](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/490)) ([7d8ef85](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/7d8ef85aa6b716ef37f4725223dfdcc1ec9ff765))

## [2.16.2](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.16.1...v2.16.2) (2026-11-19)


### Fixed

* **api:** stop a freshness push running the pod out of memory ([#481](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/481)) ([42a3352](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/42a33529c1cf202ce2fcbd01cb33bb0ca2f70838))

## [2.16.1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.16.0...v2.16.1) (2026-11-19)


### Fixed

* **api:** check the token and size of a body before reading it ([#476](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/476)) ([5cd50fc](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/5cd50fcaa65b5427e27c71750e5c8c8c0048d5ff))
* **api:** keep /health answering while a slow selection runs ([#480](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/480)) ([9f5cca8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/9f5cca8aad956a0c1163591f1dfdc68c03980915))
* **api:** refuse selection requests naming over 100 members ([#471](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/471)) ([a88604c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a88604c93a8970b8badb1b29598fb3439e7b81df))
* **api:** stop overlapping score pushes corrupting the cache ([#473](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/473)) ([84ea0cf](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/84ea0cf518b7c67bc2a6aed9fca5e731bf3d63a7))
* **ci:** pin CI actions and stop release tags running as code ([#472](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/472)) ([b2a14a3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b2a14a30d588608b40af0a27e281030114e6a489))
* **k8s:** stop a hung score run blocking every later run ([#470](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/470)) ([f2c2ef7](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f2c2ef77531539d8da9051e493c3156f9d157d81))
* **replay:** stop 1 bad gateway attempt breaking scoring ([#474](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/474)) ([49abba8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/49abba8521fd0c4b5fe413832df9c4c0a4078ede))
* **selection:** match request addresses regardless of case ([#469](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/469)) ([85fde9c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/85fde9c8007b7e0414530b16547eb611cc2d05bb))
* **selection:** trim oversized groups down to their target ([#468](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/468)) ([06ad454](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/06ad4541ee58493080f08d0138302605bb470c78))


### Changed

* **k8s:** update cronjob image to sha-49abba8 ([#479](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/479)) ([4951e91](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/4951e91430991b5d1aa939c43d63467e9d7211d7))

## [2.16.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.15.0...v2.16.0) (2026-11-18)


### Added

* **api:** record why each selection picked its indexers ([#466](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/466)) ([dd4ec36](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/dd4ec36dd48bc69ea9cccf7183aa44a316e9c757))

## [2.15.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.14.0...v2.15.0) (2026-11-16)


### Added

* **api:** report score constants and when freshness counts ([#464](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/464)) ([ba2f9ae](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ba2f9ae75cce4f6fd5fe549d83dab780d5c00b32))


### Changed

* **deps:** bump the service-python group with 2 updates ([#462](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/462)) ([a39d120](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a39d120f815a277924ac2b6cad589e72b6489975))
* **k8s:** update cronjob image to sha-2542b50 ([#463](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/463)) ([e5895d1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e5895d10f9a64955e6862201a01f24d35f56472e))

## [2.14.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.13.0...v2.14.0) (2026-11-13)


### Added

* **cronjob:** report each indexer's latency in milliseconds ([#450](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/450)) ([7baed01](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/7baed016331be32835bf27c545e74bee1522a958))
* **cronjob:** report each indexer's queries on each chain ([#457](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/457)) ([eebfc49](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/eebfc49c04151155db6ce3fb542265e5c9aa1c75))
* **service:** drop the network-wide score ([#458](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/458)) ([2b16778](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/2b16778ff72e95ae07d1fb3ca75b0bac04a4148c))
* **service:** multiply uptime, freshness, quality and value ([#454](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/454)) ([fdf3db1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/fdf3db11bc8ebd4d648618c8cf6e8d64d83f519f))
* **service:** pick stale indexers when no fresh one is left ([#451](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/451)) ([7619e5b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/7619e5bf86ff4b34e01ed282441242fd8d158750))
* **service:** score latency on a fixed curve ([#452](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/452)) ([7089a22](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/7089a2248dfebb2532f854e86e1515846c229227))


### Fixed

* **service:** keep a synced challenger ahead when replacing ([#456](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/456)) ([60dc1f3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/60dc1f3fe0e89f7489499e6c450fc9bccccc718f))
* **service:** score entity price against the payer's ceiling ([#449](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/449)) ([90e8d6e](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/90e8d6ec2024e8ab87a88804027306e0eb0b13be))


### Changed

* **k8s:** update cronjob image to sha-eebfc49 ([#461](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/461)) ([ca1ea39](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ca1ea398014b6dc74be3c43e657e79c2e126c900))

## [2.13.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.12.0...v2.13.0) (2026-11-13)


### Added

* **scoring:** score uptime and success per chain ([#436](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/436)) ([1a03810](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/1a038100aeca01fa72f340871c5df6eb479d0db5))
* **service:** enforce freshness on every chain by default ([#433](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/433)) ([6ed39fa](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/6ed39fa5e5e101021105ae109fb4c99ea727cb19))
* **service:** mark indexers whose checks stop counting ([#438](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/438)) ([a69e1b2](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a69e1b2d20e3ad7b381335179f3c5a72d7f38d88))
* **service:** score uptime and success on their own share ([#435](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/435)) ([d456177](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d456177658d457ca6be70ee69322e68e52ef5070))
* **service:** weigh freshness when picking indexers ([#434](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/434)) ([ed2a9c8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ed2a9c8392ee7b953a44c84a78479840b2726dea))


### Fixed

* **cronjob:** build the score job image from a hashed lock ([#441](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/441)) ([a39991a](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a39991a9282af121dd5c943558de609051132a44))
* **cronjob:** refuse indexer addresses that are not public ([#439](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/439)) ([3236301](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/323630177ee28a128bd77656b787257f299fa169))
* **cronjob:** stop counting refused payments against indexers ([#432](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/432)) ([5fbbe88](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/5fbbe88110d1dd6a68b7b9d39f7bfcd2afc8e05f))
* **service:** warn once every 10 minutes when freshness lapses ([#440](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/440)) ([09e0bf9](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/09e0bf9c8583758e7093a14c659526597c8ba159))


### Changed

* **deps:** bump the service-python group with 6 updates ([#448](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/448)) ([65349ce](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/65349ce7a5ffc1478ca0a8ed3ba263fbc5fba266))
* **deps:** update opentelemetry-api past its security advisory ([#446](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/446)) ([5bd4eff](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/5bd4effa5a786a02c4e4ed3907d06982809d6209))
* **k8s:** update cronjob image to sha-a39991a ([#447](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/447)) ([c6f4e59](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/c6f4e590f357abf0ff559535b222fd72721a7f1e))

## [2.12.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.11.0...v2.12.0) (2026-11-12)


### Added

* **k8s:** let each environment configure the freshness prober ([#430](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/430)) ([663b55c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/663b55cf3c1d1faedb270a47ba4be9bdce365c30))

## [2.11.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.10.2...v2.11.0) (2026-11-12)


### Added

* **api:** add a token that can read but not push ([#405](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/405)) ([9114753](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/9114753afa3d4900285973c9a5320f3bb7436449))
* **cronjob:** check indexer freshness through the gateway ([#408](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/408)) ([2b34b39](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/2b34b39f350dbf6d4272941fd444f241cb9ab2ba))
* **cronjob:** only count freshness failures the indexer caused ([#409](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/409)) ([118ca32](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/118ca3233bd8e7056c482f68b6b555d313270b55))
* **selection:** check synced claims through the gateway ([#423](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/423)) ([b9ef264](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b9ef264867391ed69430d9665f3a72e28fa8bf3f))
* **service:** leave stale indexers out on enforced chains ([#411](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/411)) ([40f7d9c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/40f7d9c3c2cd470ffba5be14719455502017d8ee))
* **service:** record freshness checks and stale marks ([#406](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/406)) ([e1dedd8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e1dedd85e5d035e9f4a9e9f5e24c3663662c99d6))


### Fixed

* **api:** refuse unknown or oversized selection requests ([#403](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/403)) ([e2d4e7a](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e2d4e7ae78bd18d77e7d6adea156af13cf2d398e))
* **api:** stop counting sync status once it is 6 hours old ([#413](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/413)) ([942746e](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/942746e9e38fd19f7aba8e8e00a493f8b9c61d13))
* **cronjob:** carry scores over when the whole run fails ([#419](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/419)) ([ddcb406](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ddcb406c49f4e46fd37486006cfef7412c42dd30))
* **cronjob:** keep freshness checks from silently stopping ([#424](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/424)) ([d1c4265](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d1c42657afa809237171eff0066c1545039ee141))
* **cronjob:** read indexer replies whole and only up to a limit ([#401](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/401)) ([4d8d8b1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/4d8d8b1fa08e198aa3e56d357b525164817deb94))
* **cronjob:** reuse recent stake when the stake lookup fails ([#415](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/415)) ([387a59c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/387a59cb49022385ca4d0d941e3240878da36ab4))
* **cronjob:** stop indexers forging or flooding log lines ([#402](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/402)) ([ae637a9](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ae637a937f97a40e1f67701981620992c78fb25d))
* **fetcher:** trust a sync claim only with an allocation ([#404](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/404)) ([021c482](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/021c48250cec39c1926086f4cdaf5cf94be15b66))
* **selection:** stop a weak synced pick blocking a replacement ([#425](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/425)) ([c3e1a5b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/c3e1a5b4e4b2d212ef76da69bb923bb5512ac793))


### Changed

* **cronjob:** remove the same-day skip check nothing calls ([#416](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/416)) ([23e888d](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/23e888de60fa20886781c2631cefb3df1744f5df))
* **deps:** bump pytest-asyncio from 1.4.1 to 1.4.1.post1 ([#397](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/397)) ([d2cbe48](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d2cbe482f82116160b5dd9ad1669707856eb1a6e))
* **deps:** bump the cronjob-python group across 1 directory with 3 updates ([#394](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/394)) ([b241b97](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b241b97d3c7987e965f2baf63a7880ee598b906b))
* **deps:** bump the service-python group with 4 updates ([#395](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/395)) ([51b8e50](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/51b8e5095c628cbafc8d6d8b5cd5f8d899ace8ba))
* **deps:** bump types-requests from 2.33.0.20261006 to 2.33.0.20261030 ([#396](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/396)) ([0ca774e](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/0ca774ed65a15374b87acd1042d49bec4c1a54d4))
* **k8s:** update cronjob image to sha-118ca32 ([#429](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/429)) ([833986c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/833986c859476a981587bf613c09215c61378a5b))


### Documentation

* **readme:** explain how an extreme stake-to-fees ratio scores ([#407](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/407)) ([80d1adb](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/80d1adba553912356b241d526c0abaf1ee3361e7))

## [2.10.2](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.10.1...v2.10.2) (2026-11-03)


### Fixed

* **cronjob:** let the GeoIP diagnostic type-check with pandas-stubs 3.1 ([#392](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/392)) ([6bf8bc8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/6bf8bc839b218987016d16fef7de00a5547b741b))
* **deps:** clear the CI failures blocking Dependabot updates ([#388](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/388)) ([f012e25](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f012e25b91321d32a5558101136b73ed94dd2176))
* **k8s:** stop the old IISA pod before starting its replacement ([#381](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/381)) ([dc691a5](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/dc691a50d4ade8f64460a7ede6537db16669dc84))


### Changed

* **deps:** bump astral-sh/setup-uv ([#387](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/387)) ([94950e4](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/94950e4e6a67b94a67f502e4f004b1936c632d08))
* **deps:** bump the cronjob-python group across 1 directory with 5 updates ([#389](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/389)) ([e36f10f](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e36f10f7a426312548700788167b46d4a93aaecd))
* **deps:** bump the service-python group across 1 directory with 12 updates ([#390](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/390)) ([5383607](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/5383607af6188082f7be8ca6c12ad6f03b9bcffd))
* **k8s:** update cronjob image to sha-6bf8bc8 ([#393](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/393)) ([591f12a](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/591f12af312fb55a2903ec92baaff3c52a7c0be2))

## [2.10.1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.10.0...v2.10.1) (2026-10-27)


### Changed

* **deps:** bump astral-sh/setup-uv ([#378](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/378)) ([519cc98](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/519cc9864b92bf221c0b27d1a9aa223b5e3dcfca))
* **deps:** bump the service-python group with 4 updates ([#380](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/380)) ([83263fe](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/83263feb198efe51e8e096a6d70dbfabb2b27484))
* **k8s:** update cronjob image to sha-500224b ([#376](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/376)) ([66282d3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/66282d361c598aba6d7e2357e666c4473897a475))

## [2.10.0](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.9.8...v2.10.0) (2026-10-27)


### Added

* **api:** report each indexer's score per chain ([#343](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/343)) ([3bdb81a](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/3bdb81aef5d0bacc917b92ec04ee76f9b7ec3074))
* **k8s:** run the hourly sync-status fetcher ([#338](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/338)) ([d66386e](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d66386e4023b566637ab8b1e00214f4c501e8678))


### Fixed

* **fetcher:** report unhealthy once sync-status pushes stop ([#340](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/340)) ([ec7c5c1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ec7c5c1232049c7e12518ad601d90a85cb558c41))
* **k8s:** keep the sync-status fetcher off private addresses ([#342](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/342)) ([3e392f1](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/3e392f1668f3bde4723cd729f08d02f40fbce85a))
* **scoring:** read indexer URLs before scoring starts ([#316](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/316)) ([591c31f](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/591c31f1708750cead0bc13dc819532ef61840e1))
* **scoring:** refuse to score without a network subgraph URL ([#319](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/319)) ([fe5d436](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/fe5d4363fb08e3f407b397c0e0cd690ba0b3a4c2))
* **scoring:** retry subgraph reads only when retrying can help ([#317](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/317)) ([35a0e96](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/35a0e961f39df9d32a681208d77c9b2ef4c308d6))
* **scoring:** stop scoring when indexer URLs can't be read ([#315](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/315)) ([e4cdea3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e4cdea3832c52da5cc489ada283af1bfff19350b))
* **selection:** apply the 97% rule to uptime and success rate ([#336](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/336)) ([b3e347a](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b3e347ab182dc151c6e7d31acbfc04af61a2ecc8))
* **selection:** drop indexers with an invalid per-entity price ([#311](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/311)) ([0fc75b8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/0fc75b8f353f74d69471c91a6355e99b38a44fde))
* **selection:** exclude indexers over the per-entity price cap ([#284](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/284)) ([37e09bf](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/37e09bf32b9946b29ed4e18d81abd4620690a64c))
* **selection:** reject a negative or non-numeric base price cap ([#300](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/300)) ([eba73a8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/eba73a82d1441041a415857637f68bc7ca3100a4))
* **selection:** reject negative or non-finite optimistic fees ([#313](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/313)) ([33e0981](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/33e0981d47a978cbe4b9a0a432e047a18791d727))
* **selection:** reject selection requests that send no chain ([#312](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/312)) ([ac7bda5](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ac7bda5a14802d6f21f44befb0e0b3359f74696f))
* **selection:** score against only indexers a request can pick ([#339](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/339)) ([2b2e11a](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/2b2e11aa8acc5114deb9970f5730290c12f319f9))
* stop NaN or negative advertised prices winning selection ([#308](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/308)) ([a7e53ea](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a7e53eab6031e3d7f47289efd097a36fddc40689))


### Changed

* **claude:** delete the repo's Claude Code instructions ([#356](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/356)) ([715a058](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/715a058cb5a97113c63606c6a6bbe3c81cf47c3d))
* **cronjob:** stop sending pre-scaled uptime and success ([#337](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/337)) ([0c7caef](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/0c7caef02fb7e602768b4bafbe9d4271d90908c1))
* **deps:** bump aiohttp, certifi and multidict for advisories ([#285](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/285)) ([ac3ac30](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ac3ac30355df3b562d1fbaf72d8345ecdc1806e0))
* **deps:** bump airportsdata from 20250909 to 20260905 ([#334](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/334)) ([dd68af4](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/dd68af4948bafcfd16ed923fb2055c38b9b55a2e))
* **deps:** bump faker from 39.1.0 to 40.43.0 ([#333](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/333)) ([9e1ed0b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/9e1ed0b7bf0cf37f16b448a222877067abbcab05))
* **deps:** bump multidict from 6.9.1 to 7.1.0 ([#331](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/331)) ([b70cfe7](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b70cfe75bbbc0be4cf540792fc7b868673474acd))
* **deps:** bump mypy from 1.19.1 to 2.4.0 ([#296](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/296)) ([ea5e42d](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ea5e42ddae4d045a92982c88626ba5a46d2b7a41))
* **deps:** bump pandas from 2.3.3 to 3.0.6 ([#297](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/297)) ([e6c6ae3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e6c6ae3f51356b282e581f31618bc19d6a3859ad))
* **deps:** bump pandas-stubs from 2.3.3.260113 to 3.0.5.260914 ([#299](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/299)) ([21036a3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/21036a326fe4ca6e1f0c3960dc9d73e765bb3bb9))
* **deps:** bump pyarrow from 24.0.0 to 26.0.0 ([#363](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/363)) ([b2f85aa](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b2f85aa047524f69114c78833274363cfc3a8de7))
* **deps:** bump pytest-asyncio from 0.23.3 to 1.4.0 ([#332](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/332)) ([13e0264](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/13e02640776d677dfb3cc3aeada922bea67c1609))
* **deps:** bump python ([#358](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/358)) ([4b3e8ab](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/4b3e8abe6992b7c9f63c70d49bca9fb57766788e))
* **deps:** bump the actions group across 1 directory with 3 updates ([#293](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/293)) ([20f4014](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/20f4014b3ce816258816474d41ee101a2c07b4b2))
* **deps:** bump the service-python group with 17 updates ([#295](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/295)) ([65e2750](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/65e275062646d9d4aaf655de70532fafb10a5396))
* **deps:** bump the service-python group with 2 updates ([#330](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/330)) ([d3a1f86](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d3a1f864f8b597429fe68bfb96025a2df755f3f7))
* **deps:** bump the service-python group with 4 updates ([#362](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/362)) ([564ece5](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/564ece50b4e17e3b66195733f294aba7409591bd))
* **deps:** bump types-requests from 2.33.0.20260408 to 2.33.0.20261006 ([#298](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/298)) ([c1beefa](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/c1beefa38e0bf080abdb5df3ad4af23ef4ee0ec9))
* **deps:** have Dependabot bump Python deps and base images ([#286](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/286)) ([d5456d2](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d5456d2a2047be06650d484aeeed7ef960fbcf22))
* **deps:** update airportsdata requirement in /cronjobs/compute_scores ([#292](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/292)) ([13d76c8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/13d76c84084814e5b0d0f343c74f2be08ccd5d88))
* **deps:** update base58 requirement in /cronjobs/compute_scores ([#329](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/329)) ([1f6fdee](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/1f6fdee67e2b9c4a10c9a17d3049a506188b4c8e))
* **deps:** update confluent-kafka requirement ([#290](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/290)) ([d970efb](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d970efbc6721ade7765bdf2aeb0e4479eeb494d5))
* **deps:** update geoip2 requirement in /cronjobs/compute_scores ([#327](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/327)) ([f6878dd](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f6878dda047827a4fa905cdcf4218f4364dd1424))
* **deps:** update idna requirement in /cronjobs/compute_scores ([#289](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/289)) ([ba25ed5](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ba25ed54299e14354e2d1407687dfe4d74a9c23f))
* **deps:** update packaging requirement in /cronjobs/compute_scores ([#360](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/360)) ([26196eb](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/26196ebb365efc344db881852133be2e12a2de49))
* **deps:** update pandas requirement in /cronjobs/compute_scores ([#359](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/359)) ([a3890ad](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a3890ad32810cf2b581ae4a53d74c483140ee889))
* **deps:** update protobuf requirement in /cronjobs/compute_scores ([#288](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/288)) ([0f00e98](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/0f00e98404487144e5eab6f3a13a55376263f4c1))
* **deps:** update pyarrow requirement in /cronjobs/compute_scores ([#325](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/325)) ([01deebd](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/01deebd3ad88b93c8e6c24c20a24a00f0add0f17))
* **deps:** update requests requirement in /cronjobs/compute_scores ([#291](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/291)) ([b233591](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b2335913dfcdc16a1a1a8ef04cb0eaa235413a16))
* **deps:** update scikit-learn requirement in /cronjobs/compute_scores ([#361](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/361)) ([8e888bd](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/8e888bd3135b548d7d7fda1e23ce2d67c902fafb))
* **deps:** update scipy requirement in /cronjobs/compute_scores ([#326](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/326)) ([b9f4faf](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b9f4faf1848c4b4b504400a9ffddc97b56ddd887))
* **deps:** update tenacity requirement in /cronjobs/compute_scores ([#328](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/328)) ([fbae4ef](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/fbae4ef8b05d27f02edff93a6b4ebfe8568e9648))
* **fetcher:** stop the fetcher loading the scoring libraries ([#341](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/341)) ([ce1762e](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ce1762e15bc3c8f56ea4e36c8213ed4cd7cb1187))
* keep CI on the Python the images run ([#372](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/372)) ([a67986c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/a67986c7e992a73781b6fa98c6ee2cc9b3cd6d51))
* merge the reviewed [#314](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/314) to [#324](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/324) stack into main ([#375](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/375)) ([500224b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/500224bb4c54ad1c4fa8d32e5662d427b26928d4))


### Tests

* **subgraph:** run the pagination tests in CI ([#321](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/321)) ([2bb4a5f](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/2bb4a5f13d989e1cbb9ce72f46969c760a5e89bc))


### CI/CD

* **python:** test and audit on the Python the images run ([#370](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/370)) ([00e3e47](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/00e3e479b4ff1df50d7590a1c326cfd27437da7a))

## [2.9.8](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.9.7...v2.9.8) (2026-10-01)


### Fixed

* **k8s:** request 1Gi of local disk so the service keeps a 1Gi cap ([#280](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/280)) ([340df7d](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/340df7d4439a181ffeb9fc1b464b6dceeef33561))

## [2.9.7](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.9.6...v2.9.7) (2026-10-01)


### Fixed

* **k8s:** stop mounting unused API tokens and cap disk use ([#267](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/267)) ([c2a2498](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/c2a249878e2576978b6e18a2efc026b7bfcc5587))
* **scoring:** reject repeated keys when joining score tables ([#269](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/269)) ([dcc6145](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/dcc6145537e0c96f21dad22f7d163c20c6d521ae))


### Changed

* **api:** split up the price filter and selection logging ([#270](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/270)) ([af52ec3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/af52ec398417e587898d652a2e28128664eff874))
* **ci:** fail CI on hard-to-follow code and in-place edits ([#274](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/274)) ([dd249f7](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/dd249f730c938d1c267bb06b4d3d2f573b4eef76))
* **docker:** drop gcc from the image's package list ([#271](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/271)) ([e33b234](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e33b2340302be1e76e4f9e543b15a99c53f2a65c))
* **k8s:** update cronjob image to sha-dd249f7 ([#279](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/279)) ([ffdc0f2](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ffdc0f265f2a32d3f8e2cb8dfe8ec74da4ac5853))
* **redpanda:** split the replay loops into smaller steps ([#272](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/272)) ([10157f3](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/10157f33e4bd9e243cd80a8e3dba9448f64d5812))
* **scoring:** fix 8 code scanner warnings in the score job ([#268](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/268)) ([9dada35](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/9dada3574263140da9c40c68230feb20437aad6d))
* **selection:** split up the indexer replacement loop ([#273](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/273)) ([4afd046](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/4afd046b4b5758fe5c44852c60b2b26e6f8d0966))

## [2.9.6](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.9.5...v2.9.6) (2026-09-30)


### Fixed

* **deps:** upgrade urllib3 past its 3 known vulnerabilities ([#255](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/255)) ([8091f5b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/8091f5b74d856a914f5606b3f8632983a55cadd2))
* **processing:** stop latency scoring leaving out an indexer ([#254](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/254)) ([4e845de](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/4e845dec56daa180c4322302f767c4dbe41f4912))


### Changed

* **k8s:** update cronjob image to sha-19e222c ([#266](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/266)) ([f4a7f80](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f4a7f809bc91ac84fccea85a0de1060472815dcd))
* **processing:** split the latency model into its 3 steps ([#258](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/258)) ([8b55e33](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/8b55e33136f8b72af43a8fe651dc88553c7238f6))
* **redpanda:** share the partition read loop between the 2 passes ([#261](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/261)) ([19e222c](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/19e222cb3e88b75b42f399a4feef1831bcd759e2))
* **redpanda:** share the window and fan-out between the 2 passes ([#262](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/262)) ([e89b6ad](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e89b6ad97ae4b9b757b2baddcc17f6a8e7d31afc))
* **selection:** drive metric normalisation from 1 table ([#260](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/260)) ([b6a62fa](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b6a62fa7a7af0a30cb38433f9032e64e96617231))
* **selection:** split indexer selection into named steps ([#259](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/259)) ([c6b252f](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/c6b252f6dc61907eb19e297e6de1b5253f43af1e))

## [2.9.5](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.9.4...v2.9.5) (2026-09-30)


### Fixed

* **ci:** stop the dependency audit failing on PyPI outages ([#248](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/248)) ([577b2db](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/577b2dbde81111fc79c18a09c00dd7853a9418c8))
* **k8s:** let each environment pick the score job's topic ([#252](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/252)) ([1d87de4](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/1d87de454ca5f569b1f131e33e0f66b04c316190))
* **k8s:** point the iisa service image at the graphprotocol registry ([#247](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/247)) ([1800e08](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/1800e081e77625006050ba148282020514018268))
* **subgraph:** keep the gateway API key out of score job logs ([#250](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/250)) ([1c64f23](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/1c64f23f46b9c21f91581868beb15ca8ff0447b6))


### Changed

* **k8s:** update cronjob image to sha-1d87de4 ([#253](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/253)) ([f2db318](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/f2db318a4fd8ed57e28b156f78066316cf548bdb))

## [2.9.4](https://github.com/graphprotocol/subgraph-dips-indexer-selection/compare/v2.9.3...v2.9.4) (2026-09-28)


### Fixed

* deploy new scoring cronjob images again ([#244](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/244)) ([052c62a](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/052c62a70fd30d59c38fe2a90db4188bcc802dfd))
* **deps:** upgrade anyio past its 2 known vulnerabilities ([#245](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/245)) ([e412a4b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/e412a4b95b080a42cc36c68f02c2fbc960f2cf39))
* **processing:** seed the query sampler when no seed is given ([#236](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/236)) ([d8aa30b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/d8aa30bec10079c1d6a3f07603a6344c527a0b1d))


### Changed

* **deps:** bump google/osv-scanner-action/.github/workflows/osv-scanner-reusable.yml ([#232](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/232)) ([12d6238](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/12d6238e88d982bafc8ffd9672ebac3bebfe5e64))
* **k8s:** update cronjob image to sha-052c62a ([#246](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/246)) ([5afe042](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/5afe0428b8b440592e756e1ea966bc2aa5b01062))
* **processing:** drop the redundant invalid-UTF-8 catch ([#238](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/238)) ([891044b](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/891044bc2061759e686757d2c3d4b0c3ab0ae9ec))
* **processing:** drop the unused regression results variable ([#235](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/235)) ([94cc4dd](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/94cc4dd47ba96c5d9fd22ae6b9c5a9dc033422fa))
* **processing:** name the latency coefficient column once ([#234](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/234)) ([b8538ee](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/b8538ee5acab8010384fe12a30e29155324525e5))
* **processing:** name the standard error column once ([#233](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/233)) ([6ab6241](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/6ab6241bdc94dbb7ac827714ada8596a15988df3))
* **processing:** split score orchestration into named stages ([#237](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/237)) ([735e763](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/735e763ae499f84481feb304ad0bd8db6dd69915))
* **processing:** split the graph-node version fetch into steps ([#239](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/239)) ([ed653fa](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/ed653faf3ddaddac8a583763c24bb5e4f0c93921))
* split the iisa retry loop into steps ([#241](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/241)) ([0566da5](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/0566da5ac0a8e640a958530abf6ad0c38b67ff8b))
* split the scoring run into named stages ([#240](https://github.com/graphprotocol/subgraph-dips-indexer-selection/issues/240)) ([114807e](https://github.com/graphprotocol/subgraph-dips-indexer-selection/commit/114807edfeb491140fa3ead4e6a24d675e55c97e))

## [2.9.3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.9.2...v2.9.3) (2026-08-11)


### Fixed

* **deps:** upgrade aiohttp past its 3 known vulnerabilities ([#229](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/229)) ([0b4110b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/0b4110b22bac022b27c7ef78cabdca97148364cb))


### Changed

* **deps:** bump actions/setup-python from 6 to 7 in the actions group ([#226](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/226)) ([07f4ff4](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/07f4ff4fb839da48b60d0c4f11be0729b59d7534))
* **k8s:** update cronjob image to sha-0b4110b ([#230](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/230)) ([76dfef5](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/76dfef593690eb6fccb18f1e40667bb6f7922da3))


### Documentation

* **readme:** add a visual header and at-a-glance table ([#227](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/227)) ([48e2a0a](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/48e2a0a5db9947224b9bf21d8ddbb82c0184d3ca))

## [2.9.2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.9.1...v2.9.2) (2026-07-15)


### Fixed

* **k8s:** pin the service and network policy to the iisa namespace ([#223](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/223)) ([d38e13a](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/d38e13a2db187a8bca4ef7ee977dc811bd1f3a14))

## [2.9.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.9.0...v2.9.1) (2026-07-15)


### Fixed

* **audit:** upgrade the runner's setuptools before running pip-audit ([#221](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/221)) ([ae1c7c5](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/ae1c7c515a5248ef0f9cb5e2ac78ee53e5130b8e))
* **k8s:** let dipper reach IISA from its own namespace ([#220](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/220)) ([8b7591f](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/8b7591f816f09f60715679ba2dd7be3aab28e69a))

## [2.9.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.8.0...v2.9.0) (2026-07-13)


### Added

* expose which indexers accept direct payments ([#214](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/214)) ([01766e7](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/01766e7680ec4e66d4395182d73eb4cae3f58cf5))


### Fixed

* **deps:** upgrade click to 8.4.2 to clear a high-severity advisory ([#219](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/219)) ([2688102](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/26881022ef4bcda68f7cb0da50495b0a8c985afd))


### Changed

* **deps:** bump actions/checkout from 6 to 7 in the actions group ([#217](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/217)) ([57ac3b9](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/57ac3b955f79a69cd058fa37a60a06138512674a))
* **k8s:** update cronjob image to sha-57ac3b9 ([#218](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/218)) ([47eac10](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/47eac10c3296b0df76d9d1708890853dc8377590))

## [2.8.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.7.3...v2.8.0) (2026-06-23)


### Added

* log scoring weights so indexer scores are auditable ([#211](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/211)) ([9633f31](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/9633f31aa03d691750afa93985ac012aa280ed15))


### Changed

* **deps:** bump pydantic-settings to 2.14.2 to fix advisory ([#212](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/212)) ([6166d80](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/6166d80f9783dbc6617963f273d5431f600c9a07))
* **k8s:** update cronjob image to sha-c8c33d4 ([#210](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/210)) ([961e92a](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/961e92a1072bd04d209b0c20e4f59e314ff59405))

## [2.7.3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.7.2...v2.7.3) (2026-06-16)


### Fixed

* **deps:** update starlette to 1.3.1 to clear two known advisories ([#206](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/206)) ([cf59056](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/cf59056b3defca887f36d01495ec0011134cedfb))


### Documentation

* add a README introducing the indexer selection service ([#205](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/205)) ([a36c317](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/a36c317e1bebd367ee54397fd8c27fdc79235571))
* **readme:** correct DIPs name and who funds the agreements ([#208](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/208)) ([1dc5462](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/1dc5462889a8f7781805e7da400b83224329e20c))

## [2.7.2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.7.1...v2.7.2) (2026-06-15)


### Fixed

* **deps:** update aiohttp to 3.14 to clear two known advisories ([#200](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/200)) ([d606f5b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/d606f5bcf9fe0fcd047295f2128cf7dfe02a1a0c))


### Changed

* **k8s:** update cronjob image to sha-117fa5a ([#204](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/204)) ([81b8d7e](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/81b8d7ec6d72540b69c2308fa57e266d6e5c838a))
* **license:** add MIT license and declare it in package metadata ([#198](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/198)) ([70cbfbb](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/70cbfbb1cb73a7fd9a73f870f37dcc87eebd431a))


### Documentation

* **iisa:** describe the push-based scores flow, not the old shared PVC ([#199](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/199)) ([117fa5a](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/117fa5aa6435e4c3d360b9cb77e43083135592e6))


### CI/CD

* **permissions:** restrict the CI workflow token to read-only ([#203](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/203)) ([14eae18](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/14eae1883cdb56477e412c2a6412b63733de5cce))

## [2.7.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.7.0...v2.7.1) (2026-06-08)


### Changed

* **release:** remind to deploy the service after a release lands ([#194](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/194)) ([3946178](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/3946178873d5b303aea4864f04bc9cd267ee82c1))

## [2.7.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.6.1...v2.7.0) (2026-06-03)


### Added

* add bulk endpoint for all indexer weighted scores ([#182](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/182)) ([c729359](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/c72935907c0ef31a2fef1752ac3ca1b6b8dd469a))
* **health:** expose score age and degrade status when scores go stale ([#186](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/186)) ([10627ba](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/10627babc313b950ad91a4e75b27149c9015d6ac))
* **scores:** reject score pushes missing required columns ([#187](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/187)) ([95e6097](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/95e60978c9c236bb5609e9cb12cfb58ef452f8d3))


### Fixed

* **iisa:** make /get-score and /scores/weighted return the same score ([#192](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/192)) ([9c62a36](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/9c62a36c0a959f2f24e1993ed55a5b60d1cd5238))
* **scoring:** log the actual mode in the summary, not the input flag ([#179](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/179)) ([a923c89](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/a923c896cd7d3a4f79e5e966d78835a3c7355605))


### Changed

* **deps:** bump the actions group with 2 updates ([#191](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/191)) ([4b4e78b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/4b4e78bd4717c5ce85e99f4302febd067204b94b))
* **k8s:** update cronjob image to sha-4b4e78b ([#193](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/193)) ([fbb7568](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/fbb7568a83ac3592287369fb9ea3e0519b4bc9e4))
* put score column names in one shared place ([#188](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/188)) ([0f86810](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/0f86810de166a2b8f9bdbb8093e4742928044f49))


### Performance

* compute indexer scores in one pass, not row by row ([#190](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/190)) ([4c3898b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/4c3898bb4e8f8670ce697af502d1613a3f67c355))


### Documentation

* **selection:** trim over-long docstrings and fix two inaccurate ones ([#189](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/189)) ([f8c0612](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f8c0612aa17e82060993fbba33d0d0ccf7a72f83))
* shorten long comments and docstrings in IISA HTTP API ([#183](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/183)) ([075c246](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/075c2463b5cf0182529806be621576f88f3e96e4))

## [2.6.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.6.0...v2.6.1) (2026-05-28)


### Fixed

* **scoring:** fall back to partial when no indexer has a public IP ([#174](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/174)) ([6f5a1d2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/6f5a1d29a5d2c6ec1a430430b963d2a7a0352af6))


### Changed

* **k8s:** update cronjob image to sha-6f5a1d2 ([#178](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/178)) ([51869c5](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/51869c5589eaf896a950b02579fa0d1e33d3c449))
* **k8s:** update cronjob image to sha-e282a73 ([#177](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/177)) ([06a3482](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/06a3482f1e121305610d20c6a4b62935867b0b47))


### Documentation

* **scoring:** trim long docstrings and comment blocks ([#175](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/175)) ([e282a73](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/e282a730fd934f572437a635cbd0e79d433af241))

## [2.6.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.5.2...v2.6.0) (2026-05-27)


### Added

* **scoring:** default the graph-node version filter to strict mode ([#171](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/171)) ([df256a8](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/df256a86d5cb9a179c5bf09df378f8a413f0c9ba))


### Changed

* **k8s:** update cronjob image to sha-df256a8 ([#173](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/173)) ([11eb9c5](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/11eb9c5c074887413ceb4873a3e1d7ce25e26670))

## [2.5.2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.5.1...v2.5.2) (2026-05-26)


### Changed

* **k8s:** add a kustomization for the workload manifests ([#167](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/167)) ([7b498ca](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/7b498ca09736d3a31eddfb4a9c87a674bf0329e5))
* **k8s:** update cronjob image to sha-d928692 ([#170](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/170)) ([cecc571](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/cecc57165d4375b2855d680591cd9dc4d6511fdd))


### CI/CD

* scan dependencies for known vulnerabilities on every PR ([#169](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/169)) ([d928692](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/d9286929d0aa6941e30d1538a7cd2c43a14c64ea))

## [2.5.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.5.0...v2.5.1) (2026-05-26)


### Changed

* **k8s:** update cronjob image to sha-e126be4 ([#166](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/166)) ([3f16736](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/3f167366969ae6e9366f17f10265d7789a44c094))


### CI/CD

* **release:** document merge order on the auto-generated PRs ([#164](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/164)) ([e126be4](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/e126be4adf603d631189c5831a733dbc2f2423ae))

## [2.5.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.4.0...v2.5.0) (2026-05-26)


### Added

* exclude indexers below a minimum graph-node version ([#160](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/160)) ([81353da](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/81353da1c6c5daf940866eb920e8ca3d237ed141))


### Changed

* **k8s:** update cronjob image to sha-81353da ([#163](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/163)) ([94d646a](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/94d646ab1c88d6f7214010d66887a4628bcebe58))

## [2.4.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.3.3...v2.4.0) (2026-05-21)


### Added

* **dips:** tolerate both legacy and flat /dips/info shapes ([#157](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/157)) ([5a2ede2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/5a2ede2146fd91a527419f0f7db0eec7b76eed38))


### Changed

* **k8s:** update cronjob image to sha-5a2ede2 ([#159](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/159)) ([121e3f0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/121e3f085e403a5c2b24f8f2d3cb87970a8a8873))

## [2.3.3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.3.2...v2.3.3) (2026-05-19)


### Changed

* **k8s:** update cronjob image to sha-06472da ([#155](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/155)) ([8cab092](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/8cab0927e5a3d4c54147d5ebc68255cbf47c7109))

## [2.3.2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.3.1...v2.3.2) (2026-05-19)


### Fixed

* protect MaxMind license key and clarify GeoIP errors ([#153](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/153)) ([06472da](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/06472dab3efba87eb5ac7fb53402823b92972309))

## [2.3.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.3.0...v2.3.1) (2026-05-06)


### Changed

* **deps:** bump the actions group with 2 updates ([#148](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/148)) ([b2e4b52](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/b2e4b52a4b3da050d67ad75e9fabf7239eee3aeb))
* **k8s:** update cronjob image to sha-b2e4b52 ([#150](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/150)) ([f24ddb8](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f24ddb82366aed62eb410e789faca78e88b3005f))


### CI/CD

* publish multi-arch (amd64+arm64) service and release images ([#146](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/146)) ([386c54f](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/386c54fcf084f34fec5dc53d386c0f97fa36271d))

## [2.3.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.2.1...v2.3.0) (2026-04-21)


### Added

* **iisa:** add GET /scores endpoint for snapshot read-back ([#144](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/144)) ([7c9e85f](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/7c9e85f89731193199ab863d6baa37f60a93b808))


### Changed

* **cronjob:** make score-computation one-shot, drop HTTP+loop ([#141](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/141)) ([59fc33c](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/59fc33cbd5540c00accd090ee525e1c8f5758e73))
* **k8s:** update cronjob image to sha-59fc33c ([#143](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/143)) ([c865c34](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/c865c34223bcbc636e776e899e63a1f6b4c125bf))

## [2.2.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.2.0...v2.2.1) (2026-04-21)


### Fixed

* **k8s:** allow score-computation cronjob to push scores to iisa ([#139](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/139)) ([5b8f43b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/5b8f43bcc5f39f2849da63ba87563f6f7de93ba7))

## [2.2.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.1.1...v2.2.0) (2026-04-21)


### Added

* **cronjob:** add progress % and ETA to worker heartbeat ([#135](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/135)) ([0625077](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/0625077684f90530c6222042c63c431a2c0aa0f7))


### Changed

* **k8s:** update cronjob image to sha-0625077 ([#138](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/138)) ([053bc03](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/053bc0355b7ca9cd692cfa324dae96fa7fed8741))


### Tests

* **sync-status:** stub _fetch_all_statuses, not asyncio.run ([#136](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/136)) ([af3cbaf](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/af3cbaf827a0f86722ff8a840866c5b86af3b9ca))

## [2.1.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.1.0...v2.1.1) (2026-04-20)


### Changed

* **k8s:** update cronjob image to sha-89cd68e ([#133](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/133)) ([bae3be3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/bae3be37b9e4633a224221dcf5e799c49fb91b5d))

## [2.1.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.0.2...v2.1.0) (2026-04-20)


### Added

* **cronjob:** print 120s progress heartbeat from redpanda workers ([#128](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/128)) ([fa11e28](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/fa11e283db530e9483a644951d4da67d40eee4ff))


### Performance

* **cronjob:** cut sample-worker row memory and bound merge peak ([#130](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/130)) ([89cd68e](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/89cd68e38fc25d58572efd47f11d17bce87d8c89))

## [2.0.2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.0.1...v2.0.2) (2026-04-16)


### Fixed

* **k8s:** add imagePullSecrets to iisa Deployment ([#126](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/126)) ([5e1bc7f](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/5e1bc7fb04a0c14c90d6e3119170b34d43d4e0fc))

## [2.0.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v2.0.0...v2.0.1) (2026-04-14)


### Changed

* **k8s:** update cronjob image to sha-fa79810 ([#125](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/125)) ([328fb13](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/328fb139566e9d9ecc1df3e10f3d0a0cd9835c11))


### CI/CD

* bump deprecated github actions off node 20 runtime ([#123](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/123)) ([fa79810](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/fa7981053a221742459c6609cbb4b85b1dfc931a))

## [2.0.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v1.1.1...v2.0.0) (2026-04-14)


### ⚠ BREAKING CHANGES

* **api:** This consolidates /select-one and /select-many into a single /select-indexers endpoint. The Rust client in dipper-iisa will need updating.

### Added

* add comprehensive logging to selection pipeline ([#67](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/67)) ([abc6d0f](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/abc6d0f8ae106b77e02f994496adf1d025bf4ce4))
* add image tag to docker-compose for local builds ([1d90e58](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/1d90e583750f813db8ee0b12f4943c490a285fab))
* add indexer_scores BigQuery table schema ([#13](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/13)) ([ce4ca2c](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/ce4ca2c53af3421ce6cb4ba198055daeb722d90c))
* add justfile with build-image target ([3ea39ad](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/3ea39ad30f569fd22b73bcf945734a1eb1e5b338))
* add score computation CronJob ([#14](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/14)) ([f6083ad](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f6083add3664ee78530701062a0c9b10d930730f))
* add sync status fetcher service ([#94](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/94)) ([1e799b4](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/1e799b49e3400dece0df4c0ed288130d13de4021))
* add sync status loader and reverse index ([#93](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/93)) ([4622cd7](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/4622cd7611fb6e3db5711eecc90fef743f58b02d))
* **api:** consolidate endpoints, remove acceptance_latency, simplify selection ([#51](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/51)) ([d09d11c](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/d09d11cf93680b338460868b1859f201485f2db5))
* **ci:** add SHA-based image tags with auto-update of k8s yaml ([#42](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/42)) ([c95e2a1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/c95e2a1531d4e60a31fea92faf95767af0c3fa59))
* **ci:** migrate container registry from GCR to Docker Hub ([#31](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/31)) ([590d119](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/590d119384bb52855c2995f4f386d568e3e62dd8))
* compute real scores without GeoIP, fall back to neutral latency only ([#73](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/73)) ([0816f83](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/0816f8307380b61da7adf3cbdde34543154e6364))
* **cronjob:** add fail-fast validation for GeoIP, source data, and URL cache ([#41](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/41)) ([917bdfd](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/917bdfde56b9312ee08a0e114cd866481bf5e72c))
* **cronjob:** migrate from DB-IP to MaxMind GeoLite2 ([#40](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/40)) ([383af92](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/383af921c72e40a47742d6e7f7e91d581a65f9e1))
* deploy score computation CronJob to GKE ([#19](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/19)) ([2c3c5dd](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/2c3c5dda715135dbe6b6cd58d1e78eac92fd0fcb))
* fetch prices from indexers `/dips/info` endpoint and use prices in IISA scoring ([#61](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/61)) ([fe0d3c2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/fe0d3c2894d24dd482932a209e5a102f099a3aba))
* **http:** auto-refresh on startup, remove random fallback ([#49](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/49)) ([1999adf](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/1999adf8d2c155f871c1ae97e074dd5d8614f43c))
* improve pipeline logging and fix lat/lon schema ([#21](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/21)) ([101c3b4](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/101c3b4f83d93ac870e63a0ca831c5bdbb0688f3))
* log selection reasoning for each selected indexer ([#103](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/103)) ([3ccf904](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/3ccf904cb9710899adbfd57f746f410dbc9d5802))
* optimistic DIPs fees in stake_to_fees ([#76](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/76)) ([f9204a5](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f9204a508519e3f4962c51d338b9208391dabf78))
* optional gateway_id filter on Redpanda consumption ([#84](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/84)) ([cbfc1c9](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/cbfc1c91058f6409a420e432d3ddf4f217ee3bab))
* refactor IISA to read pre-computed scores from BigQuery ([#20](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/20)) ([31586fb](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/31586fb7ec540962218b27b55c129a7b3527e713))
* replace BigQuery with Redpanda for score computation ([#59](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/59)) ([30451e2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/30451e268cf1b038d078b6678035e4c3c3116ce5))
* scoring service with degraded mode ([#71](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/71)) ([5c5fa39](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/5c5fa3969e9485233146eb4bf09993d2347181f0))
* two-pool selection preferring synced indexers ([#99](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/99)) ([89c8b5c](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/89c8b5cb9e412f0be68e151869f9c8014689c1ef))
* wire sync status into API and selection endpoint ([#100](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/100)) ([3af9796](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/3af9796cd6d802fc3706dafbd4e726f78723b2b6))


### Fixed

* API blocklist field alignment and logging improvements ([#30](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/30)) ([81979ba](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/81979ba77b8f0a9c648afb82c058d88fcb0c03c9))
* auto-reload scores in IISA API after cronjob writes them ([c3d407a](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/c3d407a88b077a48627be09ab45a2e940fcb794e))
* **ci:** create PR instead of pushing directly to main ([#43](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/43)) ([6ad3995](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/6ad39951844f64da2b1d8a01493104faaf88e63b))
* **ci:** repair YAML block-scalar parse error in sync-manifest action ([#115](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/115)) ([ee7d509](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/ee7d5096ab567fb4347dfb1ee5eeb625b28674d7))
* correct declined_indexers type, bump coverage, expand lint scope ([#110](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/110)) ([560aa92](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/560aa9225918b3e935f2a3697691b2952ed72c17))
* **cronjob:** add fail-fast permission validation ([#34](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/34)) ([d160f78](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/d160f788247b53680f678bd1bacc7298b256eb3a))
* **cronjob:** add fail-fast validation and fix multiple bugs ([#27](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/27)) ([6937d02](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/6937d0220241b2f7b45c17c1d0421f2f3aa99075))
* **cronjob:** add timeout protection and improve logging ([#26](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/26)) ([c221ba8](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/c221ba8c832033f1ff1ffc163aec8508521d0a63))
* **cronjob:** delay bigframes import until after auth setup ([#33](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/33)) ([112cfd3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/112cfd3fedc54afc1079623878eee5209a4b6325))
* **cronjob:** ensure dst_lat/dst_lon are float64 for schema stability ([#45](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/45)) ([2fadc44](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/2fadc44911983c8b657676a04ab77cad1946996c))
* **cronjob:** improve permission error detection ([#38](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/38)) ([237d0d3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/237d0d373bcdeefb297eefc41ea1e51b5f548122))
* **cronjob:** use bigframes.connect() with explicit context ([#32](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/32)) ([60ef8bd](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/60ef8bdc8023ebd265353da0ed2c8a8c0c3b12f2))
* **cronjob:** use explicit service account auth for BigQuery ([b8223b8](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/b8223b84755799bfaae00419b69ad18d99b242cf))
* extend Redpanda consumer window to include today's data ([#82](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/82)) ([ee45bf3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/ee45bf3cece6148ee0eccf530ab3ac03444dd218))
* Get `indexer_url` from new table `metrics_subgraph_gateway_logs` ([#18](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/18)) ([edeb5db](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/edeb5db33b4e568a24d8b3328de84e1d3251790c))
* **k8s:** rename cronjob pull secret to match org convention ([#117](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/117)) ([24a2e78](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/24a2e787f2c814f77c01fd029f317987277084e4))
* make score computation deterministic and add gateway ID filter ([#106](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/106)) ([99e1a03](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/99e1a0364f770487a808d617019491c0a5f8a2ef))
* move score computation cronjob to 09:00 UTC ([#56](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/56)) ([89b3f6e](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/89b3f6e178b4507ce0a91fe5dc46220dc1bcc51b))
* **normalization:** handle NA values with optimistic scoring ([#48](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/48)) ([9675643](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/9675643e005bcb307987964fb84a7e9bc3f4a743)), closes [#47](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/47)
* remove nodeSelector for GKE Autopilot compatibility ([#23](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/23)) ([9a3aa4f](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/9a3aa4f2257920834d0a61bd222837e65b816f46))
* use network subgraph for indexer discovery ([#69](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/69)) ([745b307](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/745b3078250269b9d4978d7e0c4bf7f77c76578f))


### Changed

* **6e:** cleanup, refactor, and flatten IISA ([#24](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/24)) ([b13f83b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/b13f83b4eb4bdb4f7b0445648dca2d6bbdc315d9))
* add missing env vars to K8s manifests ([#85](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/85)) ([13f2cec](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/13f2cec6382513f076029c58b8c6b6fd1a547817))
* **cronjob:** replace ipinfo.io with DB-IP for offline GeoIP ([#29](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/29)) ([355e341](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/355e341384588fb283b1863b0b55dc2b968b85a1)), closes [#16](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/16)
* fix pricing normalisation, removal scoring, and dead IQR code ([#87](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/87)) ([0090a4b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/0090a4bd470fe9f558d43c735692f9471f881301))
* gitignore .claude/ worktree state ([b81a3bb](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/b81a3bbfedc99711e5e1cdcc004a81680a6fd990))
* **k8s:** align cronjob secret refs with graph-infra ([#66](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/66)) ([f283736](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f2837360d0715f76fb0683eec91b2811e28fcfc7))
* **k8s:** update cronjob image to sha-2fadc44 ([#46](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/46)) ([5ed4e72](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/5ed4e72408293bf76e1f0be7f22b99ad9e68551e))
* **k8s:** update cronjob image to sha-6ad3995 ([#44](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/44)) ([a61558e](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/a61558eb6fa931480b6d574b27ccb8bcdb1b9b32))
* **k8s:** update cronjob image to sha-d09d11c ([#54](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/54)) ([c61e201](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/c61e20134dba15ba200f02cd1312b54ee8d2a85b))
* push scores to iisa over HTTP, drop shared Filestore PVC ([#119](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/119)) ([57a965b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/57a965b4e669ce5057f5a0faa4310fab81dfb221))
* remove 3 skipped flaky tests ([#101](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/101)) ([a2f805c](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/a2f805c8f24bd79692cf34e93809005955b38a50))
* remove dead avg_sync_duration column ([#89](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/89)) ([679a302](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/679a3025380507f29ec2000b19040904dc7c0fe6))
* remove dead test code for existing_dips_agreements and orphaned methods ([#80](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/80)) ([2cfc036](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/2cfc0362b847eddc1c7244bde3024a4e7d491e8c))
* remove IQR deviation from stake_to_fees scoring ([#78](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/78)) ([fa4ad70](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/fa4ad70891d071a1b6d4dae7e0ae463efe7b240b))
* rename _notify_iisa_refresh to _refresh_iisa_scores ([e17881b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/e17881bc0a1fd20473d9d236012e597800057772))
* use GRT per billion entities instead of per million ([#64](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/64)) ([d13fbe8](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/d13fbe856fcf55c33764746082c7b7b2f2b8e919))


### Performance

* use ProcessPoolExecutor for parallel partition consumption ([#97](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/97)) ([818a470](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/818a470644908aa2b68b058d6a38e05858982679))


### Tests

* add coverage for pricing extraction and filtering functions ([#104](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/104)) ([f0e9284](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f0e9284063881f99d94d087df273d679302ab671))
* **iisa:** add comprehensive tests for iisa_http_endpoints.py ([#35](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/35)) ([4c39404](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/4c39404acb18e51ab11d25e20a4a44b21e110e7a)), closes [#25](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/25)


### CI/CD

* add GHCR workflow for IISA service image ([#63](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/63)) ([bdfac35](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/bdfac35ca9c57fb466ba7ba9c0da66eec2a7dbbd))
* add mypy type checking to CI workflow ([#107](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/107)) ([7ad8e2a](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/7ad8e2a0cae1f4b70123f2e6acff34c186114f93))
* bridge release-please releases to build-release-image via dispatch ([#122](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/122)) ([d652289](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/d652289b72372fe5f02c7501385d180b9d4037d6))
* publish versioned iisa image on v* tag push ([#121](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/121)) ([0b034c1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/0b034c1e611aaf0f7ee2fef5d60b04f02460c41a))
* rename docker images to match repo name and move cronjob to GHCR ([#113](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/113)) ([3e530ce](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/3e530ceb402ff9d79eee8fd26eef04b027db697a))
* use github.repository for image name ([f40e347](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f40e347b1f43d0312d3581797cbc62b8f06d1c9b))

## [1.1.1](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v1.1.0...v1.1.1) (2026-01-14)


### Fixed

* **ci:** prevent sync-manifest from downgrading manifest version ([ac8954c](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/ac8954c5b3b17147996819bceca301cb22261031))


### Changed

* auto-sync manifest to 1.0.0 (was 1.1.0) [skip ci] ([2cd2c2d](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/2cd2c2da0e66c801b835c4eb6592959ff8232b78))
* auto-sync manifest to 1.1.0 (was 1.0.0) [skip ci] ([7a7b182](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/7a7b1828fef3e41d82ac6f4c0e6d24d1a76a895b))

## [1.1.0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/compare/v1.0.0...v1.1.0) (2026-01-14)


### Added

* **api:** add blocklist and declined_indexers to selection request ([#8](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/8)) ([0092520](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/0092520f45dd745477b39f6c2a20fb8c5e7c7688))


### Fixed

* **dev:** add missing test dependencies ([#7](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/7)) ([885d70b](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/885d70bfce216de3f0f01b0a2927cd5e94893a11))


### Changed

* auto-sync manifest to 0.0.0 (was 1.0.0) [skip ci] ([ce65387](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/ce65387bbe94338b5bf3f05d67ac8894f443c8a6))
* auto-sync manifest to 1.0.0 (was 0.0.0) [skip ci] ([ed63176](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/ed6317609cf61f586f61bacd8f1ba9aa9292b572))

## 1.0.0 (2026-01-13)


### Added

* **iisa-service:** add FastAPI HTTP service ([bdd4d4e](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/bdd4d4e08eefe144e54110d4c923f890f8f0236f))
* **iisa:** add core IISA library ([1c426d0](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/1c426d06b39ee1dbef30b88659ef5f2b8be4ff56))


### Changed

* auto-sync manifest to 0.0.0 (was 0.1.0) [skip ci] ([9f97100](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/9f9710050b0b42b436ee2d535e2c9c061fe977e6))
* initial project setup and containerization ([f6bffb4](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/f6bffb484acc1ca3323a08fdc5f78fec56821ac4))


### Infrastructure

* **k8s:** add Kubernetes deployment manifests for IISA ([#2](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/2)) ([51ef538](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/51ef53897f9a2ff6a3cc6cac8b2266b3d3a9fb94))


### Tests

* add comprehensive test suite ([b76e390](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/b76e3907a1e19ce95c4c188a5d8e3146a544b341))


### CI/CD

* **release:** add release-please for automated releases ([#3](https://github.com/edgeandnode/subgraph-dips-indexer-selection/issues/3)) ([a4d015c](https://github.com/edgeandnode/subgraph-dips-indexer-selection/commit/a4d015c57620e3107de0cad0ba29da23cc533714))
