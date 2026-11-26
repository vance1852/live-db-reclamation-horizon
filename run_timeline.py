"""按资料目录的 timeline.json 重放操作序列并输出每步结果。

每行输出一个 JSON：该时刻动作的结构化结果；最后一行是最终状态
（容量、各范围保留条件与可释放字节、未决回收操作、各消费者位置）。

~~~sh
python3 run_timeline.py fixtures/range-vacuum-crosses-consumer-expiry main-replay.db --role main
~~~
"""

import argparse
import json
from pathlib import Path

from load_sample import load_sample
from versionstore import VersionStore


def run_timeline(source, target, role="main"):
    """装载 source 指定的资料，重放时间线，返回每步结果及最终状态。"""
    source = Path(source)
    target = Path(target)
    catalog = json.loads((source / "catalog.json").read_bytes())
    records = json.loads((source / "timeline.json").read_bytes())
    load_sample(source, target, role)
    results = []
    with VersionStore(target, capacity_bytes=catalog["limits"]["capacity_bytes"]) as store:
        for record in records:
            results.append(
                {
                    "at": record["at"],
                    "action": record["action"],
                    "result": store.dispatch(record["action"], record["args"], at=record["at"]),
                }
            )
        results.append({"at": None, "action": "status", "result": store.status()})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="资料目录")
    parser.add_argument("target", type=Path, help="新建数据库")
    parser.add_argument("--role", default="main", help="输入数据库角色")
    args = parser.parse_args()
    for entry in run_timeline(args.source, args.target, args.role):
        print(json.dumps(entry, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
