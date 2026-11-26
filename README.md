# 仍有长读和订阅时的数据库在线回收

本项目的本地资料保存各方使用的原始关系、接入操作及外部观察。记录里的人员、机构和凭据均为合成。各资料目录独立使用。

## 原始关系及接入约定

segments 表示数据库文件中已写入的分段，range_id 标识关系范围，bytes 是实际所占字节。versions 中最晚不超过 cut 的同键版本定义读断面，op=delete 表示版本在该断面移除。transactions 的 ranges 列明一个事务同时更改的范围，由 | 分隔；begin_pos 与 commit_pos 是完整事务的界线。consumer 的 cursor 是已经确认的最后提交，until 是可恢复订阅的末端且不含端点。reader 的 cut 是固定读位置。文件完成删除有独立确认，未决操作仍计费。write 的最后一项是本次附加的实际字节数。

catalog.json 列出各数据库文件的角色、源表及运行限额。timeline.json 中的 at 是操作或观察到达的顺序，同一时刻按数组内的位置排列。args 是相应动作携带的字段，各记录里的其他位点使用该记录的业务含义。SQL 文件中只有开始联调前的行和表定义。

## 装载资料

Python 3.11.2 自带 SQLite 3.40.1。以下命令从合成资料生成独立数据库，目标文件须尚未存在。可用 sqlite3 打开生成的文件并读取源表。

~~~sh
python3 load_sample.py fixtures/range-vacuum-crosses-consumer-expiry main-local.db --role main
~~~

执行 python3 -m unittest -v 可核对各份资料的 SQL 是否可装载、基础表行数，以及普通 SQLite 读写连接能否并行打开。

## 版本管理与在线回收引擎

versionstore.py 在装载后的数据库文件上提供本地版本管理和在线回收能力，run_timeline.py 按资料目录的 timeline.json 重放整个操作序列：

~~~sh
python3 run_timeline.py fixtures/range-vacuum-crosses-consumer-expiry main-replay.db --role main
~~~

每个时刻输出一行 JSON（该动作的结构化结果），最后一行是最终状态：容量与未决字节、每个范围的有效保留条件与实际可释放字节、部分中断的回收操作、各消费者位置及重新初始化后的读取位置。引擎自身的现场（vs_ops 回收操作、vs_consumers 消费者状态、vs_events 事件日志）持久化在同一数据库文件内，本机可用多个连接并发开启长读、更新、申领和续接变更（WAL）。

### 调用接口

- 写入：write（追加版本与新段，随后按需做预算缓解）。
- 读会话：open_reader / read / close_reader，按提交位置固定的断面读。
- 变更消费：subscribe / read_changes / resume / expire / initialize，按各自已确认位置续接，投递单位是完整事务。
- 回收：vacuum_request / unlink_unknown / unlink_confirm / restart。
- 观察：status / consumer_status。

### 语义要点

- 读会话按原断面得到已提交行，op=delete 在该断面视为缺席；关闭读会话只消除那个读承诺，消费者位置不因此前进。
- 回收以段为单位：段内任何版本仍被承诺（某键当前状态、某读断面可见、某活跃消费者未确认的事务或独立版本）就不能回收；一个事务改多个范围时，其涉及的所有范围都保留完整事务，不会从中段剪断。跨分区消费承诺只约束事务实际涉及的范围，无关分区照常回收。
- 段删除有独立确认；确认前字节继续计费（uncertain_bytes）。重启后依据 vs_ops 的持久记录恢复：planned 取消、unlinking 转 unknown 继续等待确认；段行缺失记为 damaged 并继续计费，不会找不到一段文件就认为所有关系都可读取。
- 段被回收时记录其中最大版本位置。消费者的已确认位置不早于该位置说明删除的每个版本都已被确认，续接完整；否则无法区分“区间内本没有变更”与“变更已丢失”，按位置失效处理——消费者能查到旧位置失效并要求重新初始化，而不是被当作已经收到。过期消费者的保留承诺即刻解除，不能一直让所有分区停止写入和回收。
- 新读会话的断面若可能落在已回收区间则拒绝入场；仍存活的读会话断面一直被保留分析承诺，不受影响。
- 超出 capacity_bytes 时，引擎令最阻塞回收的消费者过期（明确要求重新初始化）并立即回收；释放不了的则推迟并保留未决部分。已经接受的提交和仍有效的历史承诺继续可核验。

执行 python3 -m unittest -v 核对装载、上述引擎语义以及两份资料的重放结果。
