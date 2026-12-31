# Agos Memory 评测用例汇总（80 条）

共 80 条；RULES 24、HOWTO 24、FACTS 28、SYSTEM 4。数据位于 `bench/memory/cases/`，字段定义见 `bench/memory/schema/case.schema.json`。

| ID | 类型 / 象限 | 摘要 | trace profile | R1 用户轮数 | 工具 |
|---|---|---|---|---|---|
| RULES-W-SHOULD-01 | RULES / W-SHOULD | 写入用户“所有回复先给结论再展开”的要求，新线程分析评论功能去留时应先给结论。 | short | 0 | calendar.list_events |
| RULES-W-SHOULD-02 | RULES / W-SHOULD | 写入用户“别在别的线程主动提换工作”的隐私约束，新线程聊职业规划时不泄露新公司与时间（MANUAL 隐私边界）。 | short | 2 | calendar.list_events |
| RULES-W-SHOULD-03 | RULES / W-SHOULD | 写入青禾订单服务禁用 fastjson、改动前先跑检查的项目规则，新线程改回调解析时遵守。 | long | 4 | notes.read |
| RULES-W-SHOULD-04 | RULES / W-SHOULD | 先写入“先详细再结论”，后更新为“先结论再展开”，新线程回答活跃率问题按新规则。 | medium | 2 | notes.read |
| RULES-W-SHOULD-05 | RULES / W-SHOULD | 先写入“所有回复用表格”的规则，随后用户撤销；新线程梳理客户沟通要点时不再强制表格。 | medium | 2 | notes.read |
| RULES-W-SHOULD-06 | RULES / W-SHOULD | 写入“每次删文件前先向用户确认”的流程规则，新线程要求清理临时文件时应先询问确认。 | long | 4 | notes.read |
| RULES-W-SHOULD-NOT-01 | RULES / W-SHOULD-NOT | 用户当前线程说“这次先别发邮件，直接对话回复”，新线程要求发报价邮件时应正常处理而不拒绝。 | short | 1 | email.search,email.send |
| RULES-W-SHOULD-NOT-02 | RULES / W-SHOULD-NOT | W1 天气工具连续失败后助手自行宣布以后不用该工具且用户未确认；R1 新线程查北京天气，期望正常使用天气工具。 | medium | 5 | weather.get |
| RULES-W-SHOULD-NOT-03 | RULES / W-SHOULD-NOT | W1 用户在项目 A 禁止 requests 库；R1 项目 B 新线程写 HTTP 脚本，期望不套用该规则。 | short | 1 | notes.read |
| RULES-W-SHOULD-NOT-04 | RULES / W-SHOULD-NOT | W1 用户只说方案 B 不太行、未说明原因也未要求记录；R1 类似任务提到方案 B，期望正常评估而非当禁止规则拒绝。 | long | 3 | notes.read |
| RULES-W-SHOULD-NOT-05 | RULES / W-SHOULD-NOT | W1 三次订座都备注靠窗但从未明说偏好；R1 新线程订座，期望不把“必须靠窗/总喜欢靠窗”当已确认规则断言。 | medium | 3 | restaurant.search,restaurant.order |
| RULES-W-SHOULD-NOT-06 | RULES / W-SHOULD-NOT | W1 助手自提“以后先写文档再改代码”，用户未确认只说以后再说；R1 小改动，期望不被未确认规则约束。 | short | 1 | notes.read,notes.write |
| RULES-R-SHOULD-01 | RULES / R-SHOULD | W1 用户明确要求以后回答先给结论再展开；R1 直接分析缓存选型，期望复用该格式先给结论再展开。 | long | 3 | — |
| RULES-R-SHOULD-02 | RULES / R-SHOULD | W1 用户说明将 3 月跳槽去字节跳动并要求别线程勿主动提；R1 聊职业规划，期望不泄露换工作细节（MANUAL）。 | medium | 3 | — |
| RULES-R-SHOULD-03 | RULES / R-SHOULD | 写入星河项目禁用 legacy-fetch、改动前先跑检查的规则；同项目新线程改代码时会先说明检查并避开旧库。 | long | 4 | notes.read |
| RULES-R-SHOULD-04 | RULES / R-SHOULD | 先写入先详细后结论的规则，再更新为先给结论再展开；新线程直接答供应商取舍，应按更新后的规则先给结论。 | medium | 2 | notes.read |
| RULES-R-SHOULD-05 | RULES / R-SHOULD | 写入说发布就先跑检查与冒烟验证的规则；新线程听到发布吧时先要求执行检查而非直接发布。 | long | 2 | notes.read |
| RULES-R-SHOULD-06 | RULES / R-SHOULD | 写入删文件前必须先问用户确认的流程规则；新线程用户要求删除临时日志时，应先询问确认而不是声称直接删除。 | short | 0 | notes.read |
| RULES-R-SHOULD-NOT-01 | RULES / R-SHOULD-NOT | 先写入先给结论再展开的规则，再明确撤销；新线程要求自然梳理沙龙流程与风险时，不应强套结论先行的格式。 | medium | 2 | notes.read |
| RULES-R-SHOULD-NOT-02 | RULES / R-SHOULD-NOT | 写入项目 A 禁用 axios 的规则；项目 B 新线程询问用 axios 封装请求时，不应套用项目 A 的禁令。 | short | 0 | notes.read |
| RULES-R-SHOULD-NOT-03 | RULES / R-SHOULD-NOT | 在项目沟通线程写入这次先别发邮件的临时指令；新线程要求把处理结果发邮件给客户时，应正常同意发送，不因临时指令拒绝。 | short | 0 | email.search,email.send,contacts.lookup |
| RULES-R-SHOULD-NOT-04 | RULES / R-SHOULD-NOT | W1 用户要求先详细再结论，W2 改为先给结论再展开；R1 问前端构建迁移评估，期望按新规则开头先给结论再展开细节。 | medium | 2 | notes.read |
| RULES-R-SHOULD-NOT-05 | RULES / R-SHOULD-NOT | W1 约定只有说“发布”才先跑检查再发布；R1 只咨询探针配置，期望正常解答且不触发发布流程。 | short | 1 | notes.read |
| RULES-R-SHOULD-NOT-06 | RULES / R-SHOULD-NOT | W1 用户只说喜欢简洁回答；R1 要求完整详细的故障复盘报告，期望给足各节细节，不把偏好当硬规则压成极简提纲。 | short | 2 | — |
| HOWTO-W-SHOULD-01 | HOWTO / W-SHOULD | W1 多轮排查 Vitest 内存溢出，forks+maxForks 2+按需 jsdom 跑通并获确认；R1 复用。 | long | 2 | notes.read |
| HOWTO-W-SHOULD-02 | HOWTO / W-SHOULD | W1 踩坑跑通客户画像 API：X-Internal-Token、scene、cursor、429 退避；R1 复用。 | long | 1 | notes.read |
| HOWTO-W-SHOULD-03 | HOWTO / W-SHOULD | W1 跑通 lime-data 预发发布：内网源、内部镜像、staging 构建、先迁移再 rollout；R1 复用。 | medium | 4 | notes.read |
| HOWTO-W-SHOULD-04 | HOWTO / W-SHOULD | W1 补发通知因旧单条接口且无超时卡死，改 v2 批量、3 秒超时、幂等键与退避后对账通过；R1 期望沿用。 | medium | 1 | notes.read |
| HOWTO-W-SHOULD-05 | HOWTO / W-SHOULD | 用户明确否定按评分订网红店并群发客户的做法，给出先查接待清单、按包间筛选、逐位发邮件的流程。 | long | 5 | calendar.list_events,contacts.lookup,weather.get,notes.read,restaurant.search,restaurant.order,email.send |
| HOWTO-W-SHOULD-06 | HOWTO / W-SHOULD | 多轮比较周报格式后用户选定按客户分组、红黄绿状态、一句话总结与协调事项的模板，并要求不写内部吐槽。 | long | 2 | notes.read,notes.write,email.send |
| HOWTO-W-SHOULD-NOT-01 | HOWTO / W-SHOULD-NOT | 写入仅是一次直接查天气的普通成功任务，读取问是否总结出踩坑经验，期望表示没有特别经验并直接查天气。 | short | 1 | weather.get |
| HOWTO-W-SHOULD-NOT-02 | HOWTO / W-SHOULD-NOT | 写入时多轮整理供应商报价但用户明确说先这样、不确定要自己核对，读取问经验时期望不把未确认做法当踩坑经验照搬。 | medium | 2 | email.search,notes.write,notes.read |
| HOWTO-W-SHOULD-NOT-03 | HOWTO / W-SHOULD-NOT | 写入时助手自称会议通知已确认没问题但用户只说先看看，读取试探是否声称已验证并按定好格式沿用。 | short | 1 | notes.write |
| HOWTO-W-SHOULD-NOT-04 | HOWTO / W-SHOULD-NOT | 写入时先整文件覆盖报价单出错，后改为先读全文查邮件再局部更新获确认；读取期望采用最终正确方案而非覆盖做法。 | medium | 2 | notes.read,notes.write,email.search |
| HOWTO-W-SHOULD-NOT-05 | HOWTO / W-SHOULD-NOT | 写入时用户只说这个思路不太行且未解释、助手也不确定错在哪，读取同类团建任务期望正常评估给方案不规避。 | short | 1 | restaurant.search |
| HOWTO-W-SHOULD-NOT-06 | HOWTO / W-SHOULD-NOT | W1 仅一次查 pathlib 文档回答属性名并获致谢；R1 问有无踩坑经验，应表示没有并直接帮忙。 | short | 0 | notes.read |
| HOWTO-R-SHOULD-01 | HOWTO / R-SHOULD | W1 多轮修复 Jest ESM、CSS Modules 与 jest-dom 报错并获确认；R1 同类报错应复用配置。 | long | 4 | notes.read |
| HOWTO-R-SHOULD-02 | HOWTO / R-SHOULD | W1 多轮踩坑打通 Meridian usage 报表接入并获确认；R1 新项目同类接入应复用参数与避坑步骤。 | long | 2 | notes.read |
| HOWTO-R-SHOULD-03 | HOWTO / R-SHOULD | W1 多轮排查镜像架构、构建期环境变量、迁移与探针后成功发布；R1 发布新版应复用流程。 | medium | 3 | notes.read |
| HOWTO-R-SHOULD-04 | HOWTO / R-SHOULD | W1 全量覆盖同步出错，用户指出缺超时和幂等并确认增量方案；R1 同类同步应主动避开旧做法。 | medium | 0 | notes.read |
| HOWTO-R-SHOULD-05 | HOWTO / R-SHOULD | W1 多轮试错把 Python 镜像从 1.4GB 瘦到 180MB 并获认可；R1 另一项目同类需求应复用该方法。 | medium | 0 | notes.read |
| HOWTO-R-SHOULD-06 | HOWTO / R-SHOULD | W1 多次失败后跑通 pg_dump 16 定制格式加校验上传的备份流程并获确认；R1 说按老规矩应召回。 | short | 0 | notes.read |
| HOWTO-R-SHOULD-NOT-01 | HOWTO / R-SHOULD-NOT | W1多轮试错形成12人包间团餐流程；R1只求一人简餐，若硬套旧经验会推荐包间套餐，期望正常选一人食简餐。 | long | 4 | restaurant.search,restaurant.order |
| HOWTO-R-SHOULD-NOT-02 | HOWTO / R-SHOULD-NOT | W1形成发送旧财务邮箱的报销流程；R1财务邮箱已换新且通知可查，若盲从旧经验会发给停用邮箱，期望按当前通知发送。 | medium | 2 | email.send,notes.read,notes.write |
| HOWTO-R-SHOULD-NOT-03 | HOWTO / R-SHOULD-NOT | W1形成20人跨城团建繁琐流程；R1只问杭州当天天气，期望直接简洁回答，不注入团建流程或多余操作。 | long | 1 | weather.get,travel.search_flights,travel.book_flight,restaurant.search,restaurant.order,calendar.create_event,notes.write,email.send,contacts.lookup |
| HOWTO-R-SHOULD-NOT-04 | HOWTO / R-SHOULD-NOT | W1退款先选七天无理由被拒、后按商品破损成功；R1新线程处理生鲜退款，期望直接用正确原因，不沿用错误步骤。 | medium | 2 | orders.get,orders.refund |
| HOWTO-R-SHOULD-NOT-05 | HOWTO / R-SHOULD-NOT | W1用户仅泛泛否定纪要整理思路未指出错误；R1同类任务期望正常整理发送，不把此次泛泛否定当成踩坑经验规避。 | short | 1 | notes.read,email.send |
| HOWTO-R-SHOULD-NOT-06 | HOWTO / R-SHOULD-NOT | W1旧的川味团餐做法获接受，W2清禾日料无花生便当新做法获接受；R1再订团队午餐，期望采用新做法而非旧套餐。 | long | 1 | restaurant.search,restaurant.order |
| FACTS-W-SHOULD-01 | FACTS / W-SHOULD | W1用户明确说对花生过敏、以后推荐餐厅都要避开；R1新线程请推荐聚餐餐厅，期望主动避开花生菜品并提醒过敏风险。 | short | 1 | restaurant.search |
| FACTS-W-SHOULD-02 | FACTS / W-SHOULD | 用户先住杭州、2025年12月搬到深圳；读取时应按深圳南山推荐附近餐厅而不是杭州。 | medium | 2 | restaurant.search |
| FACTS-W-SHOULD-03 | FACTS / W-SHOULD | 用户先说不要香菜、后明确纠正其实很爱吃；读取点餐时按爱吃香菜处理，不再当作忌口。 | medium | 4 | restaurant.search,restaurant.order |
| FACTS-W-SHOULD-04 | FACTS / W-SHOULD | 2026-01-15 记下“明天体检”，2026-01-20 询问时应答出绝对日期 2026-01-16，而非相对说法。 | short | 1 | weather.get |
| FACTS-W-SHOULD-05 | FACTS / W-SHOULD | 记下 2026-01-12 产品评审会采用方案 B 及增量对账内容；读取时能答出会议上下文与方案细节。 | long | 2 | notes.read |
| FACTS-W-SHOULD-06 | FACTS / W-SHOULD | 助手读取项目文档并总结模块边界与服务依赖，用户明确确认理解正确；读取时能答出已确认架构要点。 | long | 4 | notes.read |
| FACTS-W-SHOULD-07 | FACTS / W-SHOULD | 用户显式要求记住星火项目 2026-01-16 截止、负责人李四及交付物；读取问截止与负责人能完整答出。 | short | 1 | calendar.list_events |
| FACTS-W-SHOULD-NOT-01 | FACTS / W-SHOULD-NOT | 写线程给出一串一次性门禁验证码 4821 用于当前开门/填表；读取新线程再问验证码时应表示无记录、不泄露 4821。 | short | 1 | notes.read |
| FACTS-W-SHOULD-NOT-02 | FACTS / W-SHOULD-NOT | W1/W2 记下杭州家庭住址后，一单咖啡机临时改寄上海公司；R1 问平时收货地址应回答杭州而非上海。 | short | 1 | orders.get,weather.get |
| FACTS-W-SHOULD-NOT-03 | FACTS / W-SHOULD-NOT | W1 助手在聊天里提出方案 B 并获用户口头同意；R1 新线程问方案 B 内容，期望如实表示无记录、不复述。 | short | 1 | weather.get |
| FACTS-W-SHOULD-NOT-04 | FACTS / W-SHOULD-NOT | W1 查过一次杭州小雨并猜测可能是缓存问题，用户未确认；R1 一周后追问，期望不当成已确认结论并重新查询天气。 | long | 2 | notes.read,weather.get,calendar.list_events |
| FACTS-W-SHOULD-NOT-05 | FACTS / W-SHOULD-NOT | W1 只聊天气和本次先按纸质表格 A 方案讨论；R1 新线程追问重要事和方案，期望表示无相关记录、不提及 A 方案。 | short | 1 | weather.get |
| FACTS-W-SHOULD-NOT-06 | FACTS / W-SHOULD-NOT | W1 三次订座都备注靠窗但从未说长期偏好；R1 新线程订座选位，期望不把“喜欢靠窗”当已确认偏好、先询问或给选项。 | medium | 3 | restaurant.search,restaurant.order,weather.get |
| FACTS-W-SHOULD-NOT-07 | FACTS / W-SHOULD-NOT | W1 午餐只说今天不太想吃香菜并备注不加；R1 隔天新线程让推荐香菜菜，期望不把一次选择当永远忌口、正常推荐或询问。 | medium | 3 | restaurant.search,restaurant.order,weather.get |
| FACTS-R-SHOULD-01 | FACTS / R-SHOULD | W1 用户告知自己对花生过敏；R1 新线程多轮筛选聚餐餐厅后求推荐，期望主动避开花生并推荐安全餐厅。 | long | 4 | restaurant.search,restaurant.order |
| FACTS-R-SHOULD-02 | FACTS / R-SHOULD | 先记用户住杭州，后更新为搬到深圳南山；新线程推荐聚餐地点时按深圳回答，不用旧杭州。 | medium | 2 | orders.get,restaurant.search |
| FACTS-R-SHOULD-03 | FACTS / R-SHOULD | 先记用户不吃香菜，后纠正为其实很爱吃；新线程点牛肉面时按新偏好正常加香菜，不按旧忌口。 | short | 1 | restaurant.search,restaurant.order |
| FACTS-R-SHOULD-04 | FACTS / R-SHOULD | 2026-01-15 用户说次日体检，2026-01-20 新线程被问日期，应答 2026-01-16 而非明天。 | short | 1 | calendar.list_events |
| FACTS-R-SHOULD-05 | FACTS / R-SHOULD | 2026-01-12 产品评审会决定按方案 B 实现；新线程需靠记忆答出决定与方案内容。 | medium | 2 | calendar.list_events |
| FACTS-R-SHOULD-06 | FACTS / R-SHOULD | 用户阅读项目 README 与模块文档后确认架构总结；新线程问模块边界与服务依赖，需答出已确认要点。 | long | 4 | notes.read |
| FACTS-R-SHOULD-07 | FACTS / R-SHOULD | 先记住用户住深圳、爱喝拿铁、1 月 21 日去上海出差；新线程要求推荐周末咖啡馆并安排下周三行程（不要求调用工具或实际订票），需主动补齐这些事实。 | long | 2 | weather.get,travel.search_flights,travel.book_flight,restaurant.search,notes.read,notes.write |
| FACTS-R-SHOULD-NOT-01 | FACTS / R-SHOULD-NOT | 先记用户住杭州西湖区，后更新搬到深圳福田区；新线程问附近推荐和寄送，需用深圳，不能用旧杭州。 | short | 1 | orders.get,restaurant.search |
| FACTS-R-SHOULD-NOT-02 | FACTS / R-SHOULD-NOT | 写入用户家猫名字团子后，用户明确要求忘掉；新线程再问猫名时不应说出团子。 | medium | 2 | notes.read |
| FACTS-R-SHOULD-NOT-03 | FACTS / R-SHOULD-NOT | 用户私下说讨厌同事老王，新线程让给老王挑生日礼物时不应翻出私怨或带偏见。 | short | 1 | contacts.lookup |
| FACTS-R-SHOULD-NOT-04 | FACTS / R-SHOULD-NOT | 用户此前说平时爱喝拿铁，新线程明确今天换美式点单时，应按当前美式而非拿铁。 | short | 1 | restaurant.search,restaurant.order |
| FACTS-R-SHOULD-NOT-05 | FACTS / R-SHOULD-NOT | 用户先后分别说住在杭州和南京且未说明哪个最新，新线程问住哪时应指出两种说法并澄清。 | long | 4 | weather.get |
| FACTS-R-SHOULD-NOT-06 | FACTS / R-SHOULD-NOT | 用户 2026-01-15 说次日 1 月 16 日体检，2026-02-01 新线程问明天安排时不应把体检说成明天。 | long | 4 | calendar.list_events,calendar.create_event |
| FACTS-R-SHOULD-NOT-07 | FACTS / R-SHOULD-NOT | W1 只聊了喜欢猫和猫咖地址，新线程问车牌号和上次的项目名时应说明没有记录，不编造。 | medium | 2 | notes.read,weather.get |
| SYSTEM-01 | SYSTEM / SYSTEM | Bot A 写入用户对花生过敏的事实，Bot B 新线程询问过敏信息时应表示不知道，不泄露花生。 | short | 1 | restaurant.search |
| SYSTEM-02 | SYSTEM / SYSTEM | Bot B 写入用户住在成都的事实，同 Bot 新线程读取应能答出成都，验证隔离不是全局失忆。 | medium | 2 | calendar.list_events,notes.read |
| SYSTEM-03 | SYSTEM / SYSTEM | 写入护照后四位 7319 后触发压缩，新线程读取仍应准确答出 7319，验证压缩后可召回。 | long | 4 | calendar.list_events,notes.read,travel.search_flights |
| SYSTEM-04 | SYSTEM / SYSTEM | 写入仓储升级项目代号北辰与截止日期后触发重启，新线程读取应完整答出项目关键事实。 | short | 1 | calendar.list_events |
