# Changelog

All notable changes to this project will be documented in this file.

## [0.3.0] - 2026-12-26

### Bug Fixes

- *(query)* Apply sort, skip and limit chained after find (#24) by @albertorizzi in [#24](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/24)
- *(query)* Let the server page aggregation results (#27) by @albertorizzi in [#27](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/27)
- *(query)* Apply or reject arguments instead of ignoring them (#29) by @albertorizzi in [#29](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/29)

### Features

- *(sessions)* Add MongoDB server sessions RPCs (#21) by @aaravmaloo in [#21](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/21)
- *(query)* Let reads run without approval and in read-only mode (#25) by @albertorizzi in [#25](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/25)
- Add an Amazon DocumentDB connection profile (#31) by @pippolino in [#31](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/31)
- Add an authentication database field to the connection form (#32) by @pippolino in [#32](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/32)
## [0.2.2] - 2026-12-08

### Bug Fixes

- *(deps)* Ship patched Rust dependencies (#19) by @debba in [#19](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/19)

### Features

- Route MongoDB connections through the host SSH SOCKS5 proxy (#13) by @vinimcorrea in [#13](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/13)
## [0.2.1] - 2026-10-25

### Bug Fixes

- *(deps)* Secure mongodb dependencies and lock release builds (#11) by @debba in [#11](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/11)

### Documentation

- Update Tabularis logo URL to packages/web-ui/public by @debba
- Use Tabularis banner and add native support banner in README by @debba

### Miscellaneous

- *(manifest)* Declare stable id and display name (#10) by @debba in [#10](https://github.com/TabularisDB/tabularis-mongodb-plugin/pull/10)
## [0.2.0] - 2026-08-30

### Bug Fixes

- *(rpc)* Align write operations with the host contract by @Robbyfuu

### Documentation

- Document the write commands and the primary key contract by @Robbyfuu
## [0.1.1] - 2026-08-04

### Features

- *(manifest)* Add MongoDB icon by @Robbyfuu
## [0.1.0] - 2026-08-04

### Bug Fixes

- *(manifest)* Satisfy the Tabularium driver-kind contract by @NewtTheWolf
- *(ci)* Include hidden .tabularium file in manifest artifact upload by @debba
- *(manifest)* Rename plugin slug to mongodb-atlas by @debba

### Documentation

- Fix Discord shields.io badge server id by @debba

### Features

- *(mongodb)* Add initial plugin implementation and release pipeline by @debba
- *(mongodb)* Support Atlas and full connection URIs by @Robbyfuu
- Migrate to the .tabularium manifest for the Tabularium registry by @NewtTheWolf

### Miscellaneous

- Update repository references to tabularis-mongodb-plugin by @debba
- Switch Discord invite URL to discord.com/invite/K2hmhfHRSt by @debba

