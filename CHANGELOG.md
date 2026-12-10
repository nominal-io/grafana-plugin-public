# Changelog

## [0.17.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.16.0...nominal-grafana-plugin@0.17.0) (2026-12-10)


### Features

* add a dataset picker to the query editor ([#269](https://github.com/nominal-io/grafana-plugin-public/issues/269)) ([b31a5a9](https://github.com/nominal-io/grafana-plugin-public/commit/b31a5a9d29b510ae1f18da5d71249cec31698dcb))
* add a Sign in to Nominal button for OAuth data sources ([#243](https://github.com/nominal-io/grafana-plugin-public/issues/243)) ([6ed2802](https://github.com/nominal-io/grafana-plugin-public/commit/6ed28029d406f007569c551c14a9bb84211942ca))
* add an Events mode to annotations ([#259](https://github.com/nominal-io/grafana-plugin-public/issues/259)) ([28119a2](https://github.com/nominal-io/grafana-plugin-public/commit/28119a200d52c05b9486603c138739892e615eb4))
* add datasets() and channels() of a dataset as variables ([#270](https://github.com/nominal-io/grafana-plugin-public/issues/270)) ([9a05901](https://github.com/nominal-io/grafana-plugin-public/commit/9a059012d6fab0c63d331c205e4ef8dc53a7b6c1))
* add log labels from SQL map columns ([#204](https://github.com/nominal-io/grafana-plugin-public/issues/204)) ([ee105a3](https://github.com/nominal-io/grafana-plugin-public/commit/ee105a3a8f6490ff17e62ac99de52aec684bfd72))
* add tag variables and ad hoc filters ([#280](https://github.com/nominal-io/grafana-plugin-public/issues/280)) ([d41bac9](https://github.com/nominal-io/grafana-plugin-public/commit/d41bac9ba6d9dad0995b3dac9dad87ce91e11f07))
* compute queries by dataset ([#268](https://github.com/nominal-io/grafana-plugin-public/issues/268)) ([ed69010](https://github.com/nominal-io/grafana-plugin-public/commit/ed69010809a624083df95d26ad520d0adbfb95ff))
* decode bucketed string channels as Arrow ([#253](https://github.com/nominal-io/grafana-plugin-public/issues/253)) ([d1fd8c5](https://github.com/nominal-io/grafana-plugin-public/commit/d1fd8c50ebe7826a4155d71752b95ff1b11808cf))
* dynamic dropdown search for template variables ([#96](https://github.com/nominal-io/grafana-plugin-public/issues/96)) ([6ed0ef0](https://github.com/nominal-io/grafana-plugin-public/commit/6ed0ef06cd04aac927281b7678c09a54e974bcdb))
* enable LTTB ([#248](https://github.com/nominal-io/grafana-plugin-public/issues/248)) ([6a4ab99](https://github.com/nominal-io/grafana-plugin-public/commit/6a4ab99c1e724ad27edd6aece4fdca89f35ac0a8))
* filter compute queries by tag ([#277](https://github.com/nominal-io/grafana-plugin-public/issues/277)) ([041a5e1](https://github.com/nominal-io/grafana-plugin-public/commit/041a5e14a8d4f22c26fa7395bdeafe6e8a126edc))
* filter log queries by args and message ([#278](https://github.com/nominal-io/grafana-plugin-public/issues/278)) ([3fccaba](https://github.com/nominal-io/grafana-plugin-public/commit/3fccabada93b24741c1278dabee22829b3af0dc8))
* logs format for SQL queries ([#201](https://github.com/nominal-io/grafana-plugin-public/issues/201)) ([5ccb89c](https://github.com/nominal-io/grafana-plugin-public/commit/5ccb89c77098531e84eb18ad1306466dd410a851))
* logs format in the SQL editor ([#202](https://github.com/nominal-io/grafana-plugin-public/issues/202)) ([1922c1e](https://github.com/nominal-io/grafana-plugin-public/commit/1922c1e2dbf6b07140625e1fd4750466709c9384))
* look up runs and add run variables ([#284](https://github.com/nominal-io/grafana-plugin-public/issues/284)) ([33ba07e](https://github.com/nominal-io/grafana-plugin-public/commit/33ba07e4323a83fb952bcdffd98e27785a3a9e85))
* name the variable behind a templated asset RID that does not resolve ([#266](https://github.com/nominal-io/grafana-plugin-public/issues/266)) ([868b67f](https://github.com/nominal-io/grafana-plugin-public/commit/868b67fc62663ecd200b5237b0d113779262928f))
* query by run from the Asset | Run editor ([#285](https://github.com/nominal-io/grafana-plugin-public/issues/285)) ([2ffddf9](https://github.com/nominal-io/grafana-plugin-public/commit/2ffddf9add4017847545a5d821f197c4316552a6))
* request Grafana's maxDataPoints for compute queries ([#256](https://github.com/nominal-io/grafana-plugin-public/issues/256)) ([bd6459a](https://github.com/nominal-io/grafana-plugin-public/commit/bd6459af5e47abcc94b012c6768dc8fd0c4e1b8d))
* require Grafana 12.4 or later ([#257](https://github.com/nominal-io/grafana-plugin-public/issues/257)) ([d824752](https://github.com/nominal-io/grafana-plugin-public/commit/d82475294026800a2feac65b132f290babbc4446))
* shade time outside the run ([#286](https://github.com/nominal-io/grafana-plugin-public/issues/286)) ([8fe807a](https://github.com/nominal-io/grafana-plugin-public/commit/8fe807aa36a63dd2f8fbf475839e46ddfd7b38a9))
* sign in to Nominal from dashboard panels ([#247](https://github.com/nominal-io/grafana-plugin-public/issues/247)) ([8356704](https://github.com/nominal-io/grafana-plugin-public/commit/83567047d1c027543f29c662a141ec371b0fff34))
* sign in to Nominal per Grafana user through Nominal OAuth ([#242](https://github.com/nominal-io/grafana-plugin-public/issues/242)) ([44b4466](https://github.com/nominal-io/grafana-plugin-public/commit/44b446632a4f157d0f04995b3a989cd1b97a4b75))
* split compute queries by tag ([#279](https://github.com/nominal-io/grafana-plugin-public/issues/279)) ([7f227fd](https://github.com/nominal-io/grafana-plugin-public/commit/7f227fd035dda4b689850c5e46108c74f39b584c))
* suggest dashboard variables in the asset and channel pickers ([#265](https://github.com/nominal-io/grafana-plugin-public/issues/265)) ([e1de34b](https://github.com/nominal-io/grafana-plugin-public/commit/e1de34b806cf1ae7c65dbf396da936c42d5f0740))


### Bug Fixes

* align bucketed numeric requests to a fixed grid ([#251](https://github.com/nominal-io/grafana-plugin-public/issues/251)) ([12c99e3](https://github.com/nominal-io/grafana-plugin-public/commit/12c99e31ca99c064bebf2375868e41320487a8b3))
* cache failed channel metadata lookups for 30s ([#192](https://github.com/nominal-io/grafana-plugin-public/issues/192)) ([14cbbea](https://github.com/nominal-io/grafana-plugin-public/commit/14cbbeaba45242ae2c32dba47fea3b10d3564c84))
* **deps:** bump github.com/klauspost/compress to v1.20.3 ([#249](https://github.com/nominal-io/grafana-plugin-public/issues/249)) ([024b88f](https://github.com/nominal-io/grafana-plugin-public/commit/024b88f935d79a7cd2d946a7513104f810557466))
* **deps:** bump golang.org/x/net to v0.62.0 ([#244](https://github.com/nominal-io/grafana-plugin-public/issues/244)) ([75ee564](https://github.com/nominal-io/grafana-plugin-public/commit/75ee564cade2645786eb4b37212d248e26dbcf1b))
* **deps:** update go dependencies (non-major) ([#239](https://github.com/nominal-io/grafana-plugin-public/issues/239)) ([11dfa6c](https://github.com/nominal-io/grafana-plugin-public/commit/11dfa6c8da28abbcd2ebc41c6db430a37dfccbf6))
* **deps:** update go dependencies (non-major) ([#245](https://github.com/nominal-io/grafana-plugin-public/issues/245)) ([ba95431](https://github.com/nominal-io/grafana-plugin-public/commit/ba9543106801043547c74463aafc39cba50b45b2))
* **deps:** update go dependencies (non-major) ([#255](https://github.com/nominal-io/grafana-plugin-public/issues/255)) ([ea24c65](https://github.com/nominal-io/grafana-plugin-public/commit/ea24c65c4cd8661deede23bd5b48a65ab8474799))
* **deps:** update go dependencies (non-major) ([#260](https://github.com/nominal-io/grafana-plugin-public/issues/260)) ([697048c](https://github.com/nominal-io/grafana-plugin-public/commit/697048ca6ced24143f1fd0fadc7e169122bee13e))
* **deps:** update go dependencies (non-major) ([#282](https://github.com/nominal-io/grafana-plugin-public/issues/282)) ([0012dc6](https://github.com/nominal-io/grafana-plugin-public/commit/0012dc6eeade1b5a4edf4ec25dec8404a76101ab))
* **deps:** update grafana frontend packages to v12.1.10 ([#225](https://github.com/nominal-io/grafana-plugin-public/issues/225)) ([a5ee40d](https://github.com/nominal-io/grafana-plugin-public/commit/a5ee40d8e476861b7ca836a554353d31330ea248))
* **deps:** update module github.com/grafana/grafana-plugin-sdk-go to v0.303.3 ([#281](https://github.com/nominal-io/grafana-plugin-public/issues/281)) ([f078738](https://github.com/nominal-io/grafana-plugin-public/commit/f078738252f151e5ab6b0625d5e9409c45ea5a95))
* **deps:** update module github.com/nominal-io/nominal-api-protos-go to v0.1.0 ([#241](https://github.com/nominal-io/grafana-plugin-public/issues/241)) ([0daa292](https://github.com/nominal-io/grafana-plugin-public/commit/0daa292f361e1af15715e4af0cc6d748d9961c33))
* **deps:** update module github.com/nominal-io/nominal-api-protos-go to v0.2.0 ([#263](https://github.com/nominal-io/grafana-plugin-public/issues/263)) ([0e5dccd](https://github.com/nominal-io/grafana-plugin-public/commit/0e5dccdddc1370a029a399f43abd38fcf3bd8fbf))
* keep a panicking catalog lookup from stopping the plugin ([#187](https://github.com/nominal-io/grafana-plugin-public/issues/187)) ([386250d](https://github.com/nominal-io/grafana-plugin-public/commit/386250d3792b17901c1e624d7eea61d0642d2456))
* keep log scrolling going past a dense millisecond ([#216](https://github.com/nominal-io/grafana-plugin-public/issues/216)) ([fc5da71](https://github.com/nominal-io/grafana-plugin-public/commit/fc5da710bb974a3185007b54d1afdae7b8230309))
* keep the inactive query mode's API fields out of saved queries ([#217](https://github.com/nominal-io/grafana-plugin-public/issues/217)) ([7bebd76](https://github.com/nominal-io/grafana-plugin-public/commit/7bebd765cc7c967e6f631fdc631d2ac59d3d344b))
* pass on the API status from the channels, assets, datascopes and channel variable routes ([#288](https://github.com/nominal-io/grafana-plugin-public/issues/288)) ([a865f38](https://github.com/nominal-io/grafana-plugin-public/commit/a865f38c443b12d6398853c0411d1c785f07c4fe))
* rank the wanted channel first in metadata search ([#153](https://github.com/nominal-io/grafana-plugin-public/issues/153)) ([fc2deb5](https://github.com/nominal-io/grafana-plugin-public/commit/fc2deb513f953eff40efb99afe6c77ca2089c320))
* recover panics in batch queries ([#188](https://github.com/nominal-io/grafana-plugin-public/issues/188)) ([abfb3d3](https://github.com/nominal-io/grafana-plugin-public/commit/abfb3d3f5c0d875ed12b5bc0c879af2ea30b39d7))
* report compute timeouts as a single timed-out request ([#293](https://github.com/nominal-io/grafana-plugin-public/issues/293)) ([c5b0971](https://github.com/nominal-io/grafana-plugin-public/commit/c5b0971a3d4706c6f07ca81a64294ad51e046fff))
* return exactly max data points rows from bucketed string and numeric queries ([#291](https://github.com/nominal-io/grafana-plugin-public/issues/291)) ([1e4dabc](https://github.com/nominal-io/grafana-plugin-public/commit/1e4dabc6f92d7e3ea545f185d66f0e3418708ddf))
* return SQL float columns that contain NaN as nullable ([#261](https://github.com/nominal-io/grafana-plugin-public/issues/261)) ([fe0663a](https://github.com/nominal-io/grafana-plugin-public/commit/fe0663aa802a21a3e5e2c6a000f693351ef001e3))
* stop logging cancelled requests as errors ([#264](https://github.com/nominal-io/grafana-plugin-public/issues/264)) ([128440e](https://github.com/nominal-io/grafana-plugin-public/commit/128440e8477d484342488b917f5b911cf167636c))
* stop the alert rule editor evaluating builder queries in a loop ([#213](https://github.com/nominal-io/grafana-plugin-public/issues/213)) ([4974a68](https://github.com/nominal-io/grafana-plugin-public/commit/4974a68ba653474a2b4e8125a95f0c07a971f5e8))
* stop the query editor from rerunning a saved query when it opens ([#292](https://github.com/nominal-io/grafana-plugin-public/issues/292)) ([8af6122](https://github.com/nominal-io/grafana-plugin-public/commit/8af61222915e36bb94ea3b49b7968722a2459553))


### Chores

* **deps:** remove unused conjure-client ([#227](https://github.com/nominal-io/grafana-plugin-public/issues/227)) ([5d71e0f](https://github.com/nominal-io/grafana-plugin-public/commit/5d71e0f22c07034d7367c1adda94eed7d4a76cb0))
* **deps:** update dependency @grafana/plugin-e2e to v4 ([#296](https://github.com/nominal-io/grafana-plugin-public/issues/296)) ([235b223](https://github.com/nominal-io/grafana-plugin-public/commit/235b22394a6ccf0fbc49a7f4261f5763dfff121e))
* **deps:** update dependency @grafana/tsconfig to v2.2.0 ([#226](https://github.com/nominal-io/grafana-plugin-public/issues/226)) ([1146f8d](https://github.com/nominal-io/grafana-plugin-public/commit/1146f8dfb1c35994b256018a7b3de8f8c99a31a0))
* **deps:** update dependency brace-expansion@&gt;&#x3d;3.0.0 &lt;5.0.11 to v5.0.12 [security] ([#221](https://github.com/nominal-io/grafana-plugin-public/issues/221)) ([e680ae7](https://github.com/nominal-io/grafana-plugin-public/commit/e680ae70d964264dc193220155e99d68fffe9a6e))
* **deps:** update dependency glob to v14 [security] ([#275](https://github.com/nominal-io/grafana-plugin-public/issues/275)) ([fc40ffd](https://github.com/nominal-io/grafana-plugin-public/commit/fc40ffd63ea773a4a8e0ae9533fa3f0f4a29050b))
* **deps:** update frontend dependencies (non-major) ([#240](https://github.com/nominal-io/grafana-plugin-public/issues/240)) ([ac577ea](https://github.com/nominal-io/grafana-plugin-public/commit/ac577ea5003a808c18124e8d4dc93c7218549003))
* **deps:** update frontend dependencies (non-major) ([#258](https://github.com/nominal-io/grafana-plugin-public/issues/258)) ([aa10263](https://github.com/nominal-io/grafana-plugin-public/commit/aa10263937f48cacd416665d40d9e17c8096fb3f))
* **deps:** update frontend dependencies (non-major) ([#276](https://github.com/nominal-io/grafana-plugin-public/issues/276)) ([ab944ab](https://github.com/nominal-io/grafana-plugin-public/commit/ab944abbbc48ff342fd6d8cf895d4851c8446b2c))
* **deps:** update frontend dependencies and group Renovate updates ([#232](https://github.com/nominal-io/grafana-plugin-public/issues/232)) ([4a288dc](https://github.com/nominal-io/grafana-plugin-public/commit/4a288dcbc1bd0e388894f7c2f451dea97ee0d2cb))
* **deps:** update github.com/nominal-io/nominal-api-go digest to 1205fd5 ([#212](https://github.com/nominal-io/grafana-plugin-public/issues/212)) ([cb355c8](https://github.com/nominal-io/grafana-plugin-public/commit/cb355c8f5354831d4086b5b67702ef521a42a237))
* **deps:** update pnpm overrides ([#224](https://github.com/nominal-io/grafana-plugin-public/issues/224)) ([565db7f](https://github.com/nominal-io/grafana-plugin-public/commit/565db7f8d77ab1d0c717466b0da4ef4456a4f617))
* **deps:** update pnpm to v10.34.9 ([#235](https://github.com/nominal-io/grafana-plugin-public/issues/235)) ([779e184](https://github.com/nominal-io/grafana-plugin-public/commit/779e1847c20fef15a2d8a8ce3f751e815074c6ec))
* **deps:** update SDK and address dependency vulnerabilities ([#219](https://github.com/nominal-io/grafana-plugin-public/issues/219)) ([fdcd4b5](https://github.com/nominal-io/grafana-plugin-public/commit/fdcd4b511dc3bceab17f05066fe79adacfb39e8e))

## [0.16.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.15.0...nominal-grafana-plugin@0.16.0) (2026-10-14)


### Features

* dashboard annotations from SQL queries ([#189](https://github.com/nominal-io/grafana-plugin-public/issues/189)) ([3ee8706](https://github.com/nominal-io/grafana-plugin-public/commit/3ee87067209bb1e991ea21c0c5ab183016ae926a))
* dashboard variables from SQL queries ([#185](https://github.com/nominal-io/grafana-plugin-public/issues/185)) ([2ebd0d6](https://github.com/nominal-io/grafana-plugin-public/commit/2ebd0d614d9fe81ccc6e13bf19b4f7376ef78651))
* name SQL series by their label values ([#190](https://github.com/nominal-io/grafana-plugin-public/issues/190)) ([a7df75f](https://github.com/nominal-io/grafana-plugin-public/commit/a7df75f506880b07388bbd8b3990aab1a55000a3))
* split long-format string SQL results into series by a value column ([#193](https://github.com/nominal-io/grafana-plugin-public/issues/193)) ([b01ad52](https://github.com/nominal-io/grafana-plugin-public/commit/b01ad52d64c422e661caf806dacacb1fe70bb2c8))


### Bug Fixes

* **deps:** update go dependencies (non-major) ([#163](https://github.com/nominal-io/grafana-plugin-public/issues/163)) ([d3244bd](https://github.com/nominal-io/grafana-plugin-public/commit/d3244bd4bb23dba4ad32608abae898e9b825f979))
* quote SQL map entries that Grafana's Extract fields would split ([#194](https://github.com/nominal-io/grafana-plugin-public/issues/194)) ([486397a](https://github.com/nominal-io/grafana-plugin-public/commit/486397ab114c01c98af9f1a59edc5ce7a52b448e))
* stop Explore crashing when a query editor picker is used ([#182](https://github.com/nominal-io/grafana-plugin-public/issues/182)) ([24a518d](https://github.com/nominal-io/grafana-plugin-public/commit/24a518d40e26388248472ae4363e49a453177330))


### Chores

* **deps:** bump Go to 1.27.2 and golang.org/x/net to v0.61.0 ([#208](https://github.com/nominal-io/grafana-plugin-public/issues/208)) ([25b0e43](https://github.com/nominal-io/grafana-plugin-public/commit/25b0e43d19e9e2f632d067b0aa15439c8340f412))
* **deps:** bump source-map-js, remove braces, and drop the minimatch override ([#209](https://github.com/nominal-io/grafana-plugin-public/issues/209)) ([a800b87](https://github.com/nominal-io/grafana-plugin-public/commit/a800b877467f425f53024033441fa98c15391262))

## [0.15.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.14.0...nominal-grafana-plugin@0.15.0) (2026-09-30)


### Features

* add a gRPC client for Nominal SQL ([#158](https://github.com/nominal-io/grafana-plugin-public/issues/158)) ([08eb1c9](https://github.com/nominal-io/grafana-plugin-public/commit/08eb1c9a41bf9793ac673cfe84fc32649009afcc))
* add a SQL query editor ([#156](https://github.com/nominal-io/grafana-plugin-public/issues/156)) ([bc32e83](https://github.com/nominal-io/grafana-plugin-public/commit/bc32e83f6a4529f04ec7181e8e977855017b3feb))
* coalesce concurrent catalog lookups with singleflight ([#150](https://github.com/nominal-io/grafana-plugin-public/issues/150)) ([fa76d57](https://github.com/nominal-io/grafana-plugin-public/commit/fa76d57e3713637c6726c2f8fcf46b9a9b148381))
* convert SQL Arrow results into Grafana frames ([#160](https://github.com/nominal-io/grafana-plugin-public/issues/160)) ([c78918d](https://github.com/nominal-io/grafana-plugin-public/commit/c78918d9170c07a79e2ac510767efb59cc45c7d4))
* execute SQL queries through the API ([2dd72a9](https://github.com/nominal-io/grafana-plugin-public/commit/2dd72a9748dd997278ed377dd38dd88ed5957182))
* expand Grafana time macros in SQL queries ([#159](https://github.com/nominal-io/grafana-plugin-public/issues/159)) ([5b31cab](https://github.com/nominal-io/grafana-plugin-public/commit/5b31cabd2bbc813951ad598b054044bdf4c2bc2b))


### Bug Fixes

* add optional workspace RID to data source settings ([#132](https://github.com/nominal-io/grafana-plugin-public/issues/132)) ([de10b81](https://github.com/nominal-io/grafana-plugin-public/commit/de10b8144f79b64f22ba62092b809b0fe0ced529))
* allow null labels in SQL time series results ([#173](https://github.com/nominal-io/grafana-plugin-public/issues/173)) ([5c7b4e2](https://github.com/nominal-io/grafana-plugin-public/commit/5c7b4e2f9bb8b2bfaedbc242a586b4a28256bc52))
* default compute point count and reject requests above 10000 ([#168](https://github.com/nominal-io/grafana-plugin-public/issues/168)) ([fa1d741](https://github.com/nominal-io/grafana-plugin-public/commit/fa1d74146b6a5f765281417a85a53882719e6e79))
* **deps:** bump brace-expansion override to 5.0.11 ([#175](https://github.com/nominal-io/grafana-plugin-public/issues/175)) ([230b12e](https://github.com/nominal-io/grafana-plugin-public/commit/230b12e643e38db5893efae8db7051954968722a))
* **deps:** update module github.com/apache/arrow-go/v18 to v18.8.0 ([#133](https://github.com/nominal-io/grafana-plugin-public/issues/133)) ([7804fdd](https://github.com/nominal-io/grafana-plugin-public/commit/7804fdd7e542b6395ee3e5b290bc84be158cd7ae))
* **deps:** update module github.com/grafana/grafana-plugin-sdk-go to v0.296.5 ([#141](https://github.com/nominal-io/grafana-plugin-public/issues/141)) ([1ac5ccd](https://github.com/nominal-io/grafana-plugin-public/commit/1ac5ccdea88fa55aa24e655781eb00b5f2019ddc))
* make SQL time series results safe for alert rules ([8c8ce82](https://github.com/nominal-io/grafana-plugin-public/commit/8c8ce8236f7f6549257ba30e5a44fc63397282c3))
* replace the resource forwarder with explicit handlers ([#144](https://github.com/nominal-io/grafana-plugin-public/issues/144)) ([bd09097](https://github.com/nominal-io/grafana-plugin-public/commit/bd0909725984315e94a9373c8cb63849d16a0b47))
* report SQL timeouts consistently when gRPC sees the deadline first ([#177](https://github.com/nominal-io/grafana-plugin-public/issues/177)) ([e422839](https://github.com/nominal-io/grafana-plugin-public/commit/e42283992fbbef6f26addd4c178c7e21460a02bf))
* skip batch kill when the server returned an HTTP error ([#136](https://github.com/nominal-io/grafana-plugin-public/issues/136)) ([71e3aef](https://github.com/nominal-io/grafana-plugin-public/commit/71e3aeffa771b6e2c7b6e6729ac6f5aecbf79c6c))
* sort SDK metric channels after customer channels ([#140](https://github.com/nominal-io/grafana-plugin-public/issues/140)) ([8c9a3a7](https://github.com/nominal-io/grafana-plugin-public/commit/8c9a3a7424e2004cd9b73d564a05050619f89634))
* store Compute queries as queryType compute ([#172](https://github.com/nominal-io/grafana-plugin-public/issues/172)) ([360f705](https://github.com/nominal-io/grafana-plugin-public/commit/360f705ffce551b7caf465b254451433a20df762))
* tolerate unexpected compute response shapes ([#129](https://github.com/nominal-io/grafana-plugin-public/issues/129)) ([82feae8](https://github.com/nominal-io/grafana-plugin-public/commit/82feae8313330d57ec54b7304e6590828a215e3f))


### Chores

* **deps:** bump google.golang.org/grpc from 1.83.0 to 1.83.1 ([#125](https://github.com/nominal-io/grafana-plugin-public/issues/125)) ([1ce9f09](https://github.com/nominal-io/grafana-plugin-public/commit/1ce9f0911ab674ea7381f62e147a8a59f8c6a350))
* **deps:** re-pin fast-uri and js-yaml for high severity CVEs ([#128](https://github.com/nominal-io/grafana-plugin-public/issues/128)) ([36f6c75](https://github.com/nominal-io/grafana-plugin-public/commit/36f6c755ed3f3195611ad1aaa39ca9576e73fae8))
* **deps:** update github.com/nominal-io/nominal-api-go digest to cfbd3ba ([#167](https://github.com/nominal-io/grafana-plugin-public/issues/167)) ([6b3ec58](https://github.com/nominal-io/grafana-plugin-public/commit/6b3ec582bb61cd54127fa6908a20a9e59a46dfe7))
* update Go toolchain to 1.26.6 ([#121](https://github.com/nominal-io/grafana-plugin-public/issues/121)) ([1d6ed9d](https://github.com/nominal-io/grafana-plugin-public/commit/1d6ed9df8341dc6c512c70196637d86b648daaad))

## [0.14.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.13.0...nominal-grafana-plugin@0.14.0) (2026-09-01)


### Features

* asset search via single combobox ([#101](https://github.com/nominal-io/grafana-plugin-public/issues/101)) ([af778d8](https://github.com/nominal-io/grafana-plugin-public/commit/af778d8af3ee300c7845cfed722e57b88a503233))
* consolidate to single asset selection flow ([#103](https://github.com/nominal-io/grafana-plugin-public/issues/103)) ([a4c417f](https://github.com/nominal-io/grafana-plugin-public/commit/a4c417f588d079036b6ead6ac60929ae3c08d3cb))
* propagate compute request cancellation ([#115](https://github.com/nominal-io/grafana-plugin-public/issues/115)) ([6cb2804](https://github.com/nominal-io/grafana-plugin-public/commit/6cb2804fc2454cb6f0827b701861978f8d0b1f7b))


### Bug Fixes

* improved channel search sorting ([#113](https://github.com/nominal-io/grafana-plugin-public/issues/113)) ([051ef6f](https://github.com/nominal-io/grafana-plugin-public/commit/051ef6fd17a7a1a318765917fe96411f2241bc4a))
* preserve sub-second time range precision in compute requests ([#106](https://github.com/nominal-io/grafana-plugin-public/issues/106)) ([301c18e](https://github.com/nominal-io/grafana-plugin-public/commit/301c18e83505d6ed5babd4a9c5e4f149c609333c))
* show asset names for resolved template variables ([#118](https://github.com/nominal-io/grafana-plugin-public/issues/118)) ([d559d64](https://github.com/nominal-io/grafana-plugin-public/commit/d559d646a7ceadd5dea0120b4c5e1003ef0e6e32))


### Chores

* bump nominal-api-go to 2026-05-20 pin for requestId + batchKillRequests ([#109](https://github.com/nominal-io/grafana-plugin-public/issues/109)) ([001b674](https://github.com/nominal-io/grafana-plugin-public/commit/001b67477a99f6961fb7161f9700c5c3e66946a5))
* re-pin stale dep overrides, prevent validator scan of node_modules ([#114](https://github.com/nominal-io/grafana-plugin-public/issues/114)) ([f2fa60d](https://github.com/nominal-io/grafana-plugin-public/commit/f2fa60d5bf7c0e96a0514c8bb903cc6aeb67e069))
* remediate dependency vulnerabilities ([#112](https://github.com/nominal-io/grafana-plugin-public/issues/112)) ([09c22cd](https://github.com/nominal-io/grafana-plugin-public/commit/09c22cd229b95679e6ad5f0965179a38306d0025))
* remediate high and critical dependency vulnerabilities ([#105](https://github.com/nominal-io/grafana-plugin-public/issues/105)) ([90afe62](https://github.com/nominal-io/grafana-plugin-public/commit/90afe62502ef74b0063f15940830b571b1c72e74))
* update Go toolchain to 1.26.5 ([#104](https://github.com/nominal-io/grafana-plugin-public/issues/104)) ([86a6e96](https://github.com/nominal-io/grafana-plugin-public/commit/86a6e96a0f9949916ecfc46485c41e6cbfd5837b))
* upgrade Grafana Plugin Go SDK to v0.296.4 and bump dep vulns ([#120](https://github.com/nominal-io/grafana-plugin-public/issues/120)) ([b9b5919](https://github.com/nominal-io/grafana-plugin-public/commit/b9b5919f65d3d3693f4dafae1883896ed30be7f8))

## [0.13.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.12.2...nominal-grafana-plugin@0.13.0) (2026-07-07)


### Features

* add a nominal.channel label to logs ([#93](https://github.com/nominal-io/grafana-plugin-public/issues/93)) ([c2d9fa3](https://github.com/nominal-io/grafana-plugin-public/commit/c2d9fa35c9f319fdae155426a7bed1b38ecdcc82))


### Bug Fixes

* avoid channel name truncatation and refresh query editor UI ([#87](https://github.com/nominal-io/grafana-plugin-public/issues/87)) ([e69a53a](https://github.com/nominal-io/grafana-plugin-public/commit/e69a53a316b527c314241e3306915dd3eed179da))


### Chores

* add plugin provenance attestation ([#90](https://github.com/nominal-io/grafana-plugin-public/issues/90)) ([b0859fa](https://github.com/nominal-io/grafana-plugin-public/commit/b0859fa57de4c39a03439592cadec44d43080815))
* **deps:** patch vulnerable transitive dependencies ([#92](https://github.com/nominal-io/grafana-plugin-public/issues/92)) ([ff10382](https://github.com/nominal-io/grafana-plugin-public/commit/ff1038296357dd691caf0814d4384e1102a7bbc7))
* update Go toolchain to 1.26.4 ([#102](https://github.com/nominal-io/grafana-plugin-public/issues/102)) ([71f1849](https://github.com/nominal-io/grafana-plugin-public/commit/71f1849d438e4815f1464ed9cc28fb25b4d7db14))
* update grafana go sdk ([#94](https://github.com/nominal-io/grafana-plugin-public/issues/94)) ([b321bb5](https://github.com/nominal-io/grafana-plugin-public/commit/b321bb50b999033dd760df3e2b8ff0330f4c5034))

## [0.12.2](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.12.1...nominal-grafana-plugin@0.12.2) (2026-05-22)


### Bug Fixes

* remove os.WriteFile from generator (plugin validation compliance) ([#79](https://github.com/nominal-io/grafana-plugin-public/issues/79)) ([a7fc8e8](https://github.com/nominal-io/grafana-plugin-public/commit/a7fc8e83b185f772934bc24610f48f6b95a41aa3))


### Chores

* **deps:** pin js-cookie to &gt;=3.0.7 to patch CVE-2026-46625 ([#81](https://github.com/nominal-io/grafana-plugin-public/issues/81)) ([7ff6e00](https://github.com/nominal-io/grafana-plugin-public/commit/7ff6e00d80d6364917558f6627248677f3a6a857))

## [0.12.1](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.12.0...nominal-grafana-plugin@0.12.1) (2026-05-21)


### Chores

* **deps:** bump protobufjs from 8.0.1 to 8.4.0 ([#74](https://github.com/nominal-io/grafana-plugin-public/issues/74)) ([5c7e487](https://github.com/nominal-io/grafana-plugin-public/commit/5c7e487b00608114eec18cd697a69a7c819d4e1a))

## [0.12.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.11.3...nominal-grafana-plugin@0.12.0) (2026-05-21)


### Features

* add unit support ([#71](https://github.com/nominal-io/grafana-plugin-public/issues/71)) ([b9a0ba9](https://github.com/nominal-io/grafana-plugin-public/commit/b9a0ba945e309940ed083c76586a21dd5c83499c))


### Bug Fixes

* trim Grafana catalog changelog ([#67](https://github.com/nominal-io/grafana-plugin-public/issues/67)) ([c3998e0](https://github.com/nominal-io/grafana-plugin-public/commit/c3998e0e381deb9eef50b7f4378be93ccc261def))


### Chores

* refresh plugin catalog README and screenshots ([#69](https://github.com/nominal-io/grafana-plugin-public/issues/69)) ([a5672dd](https://github.com/nominal-io/grafana-plugin-public/commit/a5672ddfc06e435695742a28fa338c90c243bdaa))
* User-Agent identification and improved error tracing ([#72](https://github.com/nominal-io/grafana-plugin-public/issues/72)) ([d32bc34](https://github.com/nominal-io/grafana-plugin-public/commit/d32bc34518fc9bdce449ed7a795e0825c2913350))

## [0.11.3](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.11.2...nominal-grafana-plugin@0.11.3) (2026-05-04)


### Bug Fixes

* rename Grafana plugin id for public signing ([#64](https://github.com/nominal-io/grafana-plugin-public/issues/64)) ([94e054c](https://github.com/nominal-io/grafana-plugin-public/commit/94e054caf46966453d6da8f84a648b4e024f7bd8))

## [0.11.2](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.11.1...nominal-grafana-plugin@0.11.2) (2026-05-04)


### Bug Fixes

* sign Grafana releases privately ([#62](https://github.com/nominal-io/grafana-plugin-public/issues/62)) ([ec79ee1](https://github.com/nominal-io/grafana-plugin-public/commit/ec79ee16379e7c0f0672de1ca85958dbc7ad729f))

## [0.11.1](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.11.0...nominal-grafana-plugin@0.11.1) (2026-05-01)


### Bug Fixes

* align plugin with Grafana best practices ([#60](https://github.com/nominal-io/grafana-plugin-public/issues/60)) ([ebaf216](https://github.com/nominal-io/grafana-plugin-public/commit/ebaf21652c980c183dfdc43e96c6fa563b5de064))

## [0.11.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.10.0...nominal-grafana-plugin@0.11.0) (2026-04-30)


### Features

* add log channel support ([#52](https://github.com/nominal-io/grafana-plugin-public/issues/52)) ([6419816](https://github.com/nominal-io/grafana-plugin-public/commit/64198168b99650e99db575cc69a27f1fcf5a5cc7))


### Bug Fixes

* address Grafana review feedback ([#57](https://github.com/nominal-io/grafana-plugin-public/issues/57)) ([d8b3285](https://github.com/nominal-io/grafana-plugin-public/commit/d8b3285d191f7a8a9331bdc718f19a0757ed3f4d))
* use branded plugin logo ([#59](https://github.com/nominal-io/grafana-plugin-public/issues/59)) ([9012c78](https://github.com/nominal-io/grafana-plugin-public/commit/9012c78bffdb0f2c1a1335faeed28f826dab9c9f))

## [0.10.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.9.2...nominal-grafana-plugin@0.10.0) (2026-04-22)


### Features

* multi-aggregation support for numeric series ([#42](https://github.com/nominal-io/grafana-plugin-public/issues/42)) ([4861564](https://github.com/nominal-io/grafana-plugin-public/commit/4861564605ae46caf2d11ab0c6766ae83a598cf1))


### Bug Fixes

* bump protobufjs to &gt;=7.5.5 to patch CVE-2026-41242 ([#55](https://github.com/nominal-io/grafana-plugin-public/issues/55)) ([b155e12](https://github.com/nominal-io/grafana-plugin-public/commit/b155e123e62d251d376c988e1c402d37a6f795b5))

## [0.9.2](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.9.1...nominal-grafana-plugin@0.9.2) (2026-04-11)


### Bug Fixes

* replace hardcoded styles with Grafana useTheme2() design tokens ([#48](https://github.com/nominal-io/grafana-plugin-public/issues/48)) ([82fa1a2](https://github.com/nominal-io/grafana-plugin-public/commit/82fa1a2a7c7a480f096dd2a47ab62a8bdffe1c0e))
* sanitize error responses and remove fallback HTTP client ([#49](https://github.com/nominal-io/grafana-plugin-public/issues/49)) ([d7ca9cf](https://github.com/nominal-io/grafana-plugin-public/commit/d7ca9cfac488ef052c4cf84dd106b99d8254acfc))

## [0.9.1](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.9.0...nominal-grafana-plugin@0.9.1) (2026-04-09)


### Bug Fixes

* unblock plugin release validation ([#45](https://github.com/nominal-io/grafana-plugin-public/issues/45)) ([739d7e6](https://github.com/nominal-io/grafana-plugin-public/commit/739d7e6fecdf6d070a02e0005594d795cdb76167))

## [0.9.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.8.0...nominal-grafana-plugin@0.9.0) (2026-04-02)


### Features

* arrow support for bucketed numeric series ([#38](https://github.com/nominal-io/grafana-plugin-public/issues/38)) ([713c50c](https://github.com/nominal-io/grafana-plugin-public/commit/713c50c8cd9fba21f484b0c7915f3abae756e6eb))


### Bug Fixes

* pin flatted to &gt;= 3.4.2 to resolve CVE-2026-33228 ([#39](https://github.com/nominal-io/grafana-plugin-public/issues/39)) ([8131185](https://github.com/nominal-io/grafana-plugin-public/commit/81311859e1d39f72f7f7c82d7b547a4f9c3f8620))
* scope QueryEditor animation styles and switch direct backend HTTP calls to the SDK client ([#32](https://github.com/nominal-io/grafana-plugin-public/issues/32)) ([4ebfa0e](https://github.com/nominal-io/grafana-plugin-public/commit/4ebfa0ebeeec3bf9168bbddd31b226fda64347b7))
* stop leaking caller headers through proxy ([#31](https://github.com/nominal-io/grafana-plugin-public/issues/31)) ([a9f8827](https://github.com/nominal-io/grafana-plugin-public/commit/a9f8827dbc27d1827964ce1157a2905b583162d8))

## [0.8.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.7.0...nominal-grafana-plugin@0.8.0) (2026-03-19)


### Features

* enable front end template variable support for channel select ([#28](https://github.com/nominal-io/grafana-plugin-public/issues/28)) ([48517e5](https://github.com/nominal-io/grafana-plugin-public/commit/48517e55eb67fbf5f6a92d86b2ca21da0802cb38))


### Bug Fixes

* cache asset and channel lookups in inferMissingChannelDataType (backend) ([#34](https://github.com/nominal-io/grafana-plugin-public/issues/34)) ([beae629](https://github.com/nominal-io/grafana-plugin-public/commit/beae6297d50bd0420f71158c6b92e897ec95f9cd))
* CVE-2026-32141 ([#30](https://github.com/nominal-io/grafana-plugin-public/issues/30)) ([a813b82](https://github.com/nominal-io/grafana-plugin-public/commit/a813b8241216b78a5041f9004b77c363abb62e89))
* infer string channel types for templated queries ([#27](https://github.com/nominal-io/grafana-plugin-public/issues/27)) ([76aea57](https://github.com/nominal-io/grafana-plugin-public/commit/76aea57688fff1876d46eb4960e5df10d1460bfb))
* use grafana's maxDataPoints to improve query performance ([#33](https://github.com/nominal-io/grafana-plugin-public/issues/33)) ([dd2c1e1](https://github.com/nominal-io/grafana-plugin-public/commit/dd2c1e12364c760b21d2a14436ee75b5f973f89d))


### Chores

* **deps:** bump google.golang.org/grpc from 1.78.0 to 1.79.3 ([#36](https://github.com/nominal-io/grafana-plugin-public/issues/36)) ([825fcf3](https://github.com/nominal-io/grafana-plugin-public/commit/825fcf3b6f6b5affd5bd2744f2b53df8d14625ef))

## [0.7.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.6.0...nominal-grafana-plugin@0.7.0) (2026-03-10)


### Features

* improve query build UX ([#9](https://github.com/nominal-io/grafana-plugin-public/issues/9)) ([261c27a](https://github.com/nominal-io/grafana-plugin-public/commit/261c27a38628a39a29e72f235c901a1c1b5bfad1))

## [0.6.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.5.1...nominal-grafana-plugin@0.6.0) (2026-02-28)


### Features

* add string/enum channel support ([#17](https://github.com/nominal-io/grafana-plugin-public/issues/17)) ([e74505d](https://github.com/nominal-io/grafana-plugin-public/commit/e74505de0f1e07c8c5dec4ae6a67527f4415c544))
* add template variable support for assets, data scopes, and channels; drop RID from series name ([#8](https://github.com/nominal-io/grafana-plugin-public/issues/8)) ([0039a1e](https://github.com/nominal-io/grafana-plugin-public/commit/0039a1ee1f67b311f39dec3914b58fd7961cc6ea))


### Bug Fixes

* **deps:** update github.com/nominal-io/nominal-api-go digest to 89e4ad6 ([#11](https://github.com/nominal-io/grafana-plugin-public/issues/11)) ([52e17d2](https://github.com/nominal-io/grafana-plugin-public/commit/52e17d2d94ec32b8492fffb488b0b0d624c82377))
* update compute API imports from scout/compute/api to scout/compute/api1 ([#19](https://github.com/nominal-io/grafana-plugin-public/issues/19)) ([5bb74df](https://github.com/nominal-io/grafana-plugin-public/commit/5bb74dfb7ebfc8d6d8e1c5e8e947d9a514856e3a))

## [0.5.1](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.5.0...nominal-grafana-plugin@0.5.1) (2026-02-26)


### Bug Fixes

* change renovate config ([dd8c0e6](https://github.com/nominal-io/grafana-plugin-public/commit/dd8c0e69e55b1704ed01b8d5725e56abf04721fc))
* fetch channel options dynamically on search input instead of loading static paginated list on asset selection ([#15](https://github.com/nominal-io/grafana-plugin-public/issues/15)) ([515824e](https://github.com/nominal-io/grafana-plugin-public/commit/515824e32d437d9a42d291a779f9858918544124))
* force minimatch ^10.2.4 for CVE ([#16](https://github.com/nominal-io/grafana-plugin-public/issues/16)) ([557f881](https://github.com/nominal-io/grafana-plugin-public/commit/557f8815220adef621ed76637fc5eaee124fc31f))

## [0.5.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.4.0...nominal-grafana-plugin@0.5.0) (2026-02-20)


### Features

* batch queries into single API call for improved performance ([#5](https://github.com/nominal-io/grafana-plugin-public/issues/5)) ([9136453](https://github.com/nominal-io/grafana-plugin-public/commit/9136453b38cc56f30a47a9b429b2347c2c105147))

## [0.4.0](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin@0.3.5...nominal-grafana-plugin@0.4.0) (2026-02-06)


### Features

* **review:** add reviewer bootstrap dashboard provisioning ([#3](https://github.com/nominal-io/grafana-plugin-public/issues/3)) ([0d1899f](https://github.com/nominal-io/grafana-plugin-public/commit/0d1899f7d0f7bd7cf5a6f352f7277ac34588666e))

## [0.3.5](https://github.com/nominal-io/grafana-plugin-public/compare/nominal-grafana-plugin-v0.3.4...nominal-grafana-plugin@0.3.5) (2026-02-05)


### Chores

* document release automation ([#2](https://github.com/nominal-io/grafana-plugin-public/issues/2)) ([b004e95](https://github.com/nominal-io/grafana-plugin-public/commit/b004e9501a8f6588fde228b1bf39c08e310a302e))
* public repo link + release bootstrap ([9323657](https://github.com/nominal-io/grafana-plugin-public/commit/932365771f637c48aca7ad20c187f0711a5819c1))
