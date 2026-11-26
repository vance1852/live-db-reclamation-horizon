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
