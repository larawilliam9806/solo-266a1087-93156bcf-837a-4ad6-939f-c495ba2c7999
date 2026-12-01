# 订单库换号演练台

一个 Flask + 本地 PostgreSQL 的演练页：值班员可以挂起两笔入库事务，分别提交，
核对每笔**实际使用的数据库账号**；两笔都占着连接时，还能用有效或无效的连接配置
发起换号，观察排队中的入库请求如何被新账号接手、以及试连失败时如何继续使用旧账号。

发现两套账号查单结果对不上时，可以在页面发起**订单对照**：应用按演练配置中
旧账号和新账号各自的 PostgreSQL 角色，在**同一份已提交快照**上各查一遍订单号，
列出各自独有的订单；查失败就显示对应账号和原因。

## 快速开始

```bash
docker compose up --build
```

打开 <http://localhost:8080>。

* 数据库：PostgreSQL 16，库 `orders`，初始化脚本 `db/init.sql`。
* 两个登录角色模拟两套账号，指向同一个订单库：
  * `order_old` / `oldpass`（页面上的「旧账号」）
  * `order_new` / `newpass`（页面上的「新账号」）
* 应用默认只使用 `order_old`；换号时由页面提交新的 DSN，应用先试连，成功才切换。
* `orders` 表启用了行级安全：每个角色只能看到 `db_user = current_user` 的行，
  也就是只看得见自己写入的订单——两套账号查单结果因此天然对不上。

停止并清空数据：

```bash
docker compose down -v
```

注意：行级安全策略写在 `db/init.sql` 里，只在全新数据卷上执行；如果之前启动过，
先 `docker compose down -v` 再重新 `up --build`。

## 演练脚本

1. 连续点两次 **挂起入库 A**（或 A、B 各一次）：两个连接名额都被借走，事务保持
   `idle in transaction`，页面显示各笔的 `current_user`。
2. 点 **追加排队入库**：没有名额，它进入队列，账号一栏显示“待定”。
3. 用 **有效配置** 发起换号（页面上有“填入有效配置”按钮）：
   * 换号被受理，但两笔挂起事务仍占着名额，状态显示“等待名额”；
   * 提交其中一笔挂起事务，名额一空出来，应用**先试连新账号**，成功后才让排队的
     入库使用新账号；
   * 另一笔一直借着的连接不受影响，照常提交，记录仍是旧账号；
   * 试连结束后再发起的入库直接使用新账号。
4. **重置演练**，改用 **无效配置** 发起换号：
   * 同样先等名额；名额释放后试连失败，页面报错并显示失败原因；
   * 排队中的入库继续使用旧账号建连，不会被坏配置拖垮。
5. 页面顶部与「连接名额」卡片实时显示占用数，**任何时刻都不超过 2**，试连和对照
   都占名额。

## 订单对照（复现单边可见）

行级安全让每笔订单只对写入它的角色可见，所以换号前后提交的订单，两套账号查出来
不一样。对照一轮就能列出差异：

1. 换号前提交一笔入库（写入 `order_old`），再完成一次有效换号后提交一笔
   （写入 `order_new`）。
2. 点 **发起对照**：
   * 应用以旧账号角色开 `REPEATABLE READ` 事务，`pg_export_snapshot()` 导出快照，
     查出旧账号可见的订单号；
   * 再以新账号角色开同事务级别的事务，`SET TRANSACTION SNAPSHOT` 导入**同一份
     快照**，查出新账号可见的订单号；
   * 两边都查成功，页面列出「仅旧账号可见」和「仅新账号可见」的订单号；
   * 任意一边失败（如密码被改、角色被回收），页面显示对应账号和失败原因，
     不列差异。
3. 对照与入库、试连**共用两个连接名额**：两笔挂起占满时对照会排队等名额，页面
   照常刷新进度（等待名额 → 旧账号导出快照 → 新账号导入快照 → 完成）；提交或
   回滚挂起的入库即可腾出名额。同一时间只跑一轮对照，重复发起会被拒绝。
4. 对照只借用名额，不改变当前账号：**入库账号仍由换号操作决定**。

也可以用 SQL 手动复现单边可见（超级用户绕过行级安全，直接代写一行）：

```bash
# 写一笔只有旧账号可见的历史单
docker compose exec db psql -U postgres -d orders -c \
  "INSERT INTO orders (order_no, account_label, db_user, note) \
   VALUES ('ORD-LEGACY-1', '旧账号', 'order_old', '历史遗留单');"

# 两个角色各查一遍，结果对不上
docker compose exec db psql -U order_old -d orders \
  -c "SELECT order_no, db_user FROM orders ORDER BY id;"
docker compose exec db psql -U order_new -d orders \
  -c "SELECT order_no, db_user FROM orders ORDER BY id;"
```

然后在页面点 **发起对照**，「仅旧账号可见」一栏就会列出 `ORD-LEGACY-1`。

核对连接与全量订单（超级用户不受行级安全限制）：

```bash
docker compose exec db psql -U postgres -d orders \
  -c "SELECT usename, state, query FROM pg_stat_activity WHERE datname='orders';" \
  -c "SELECT order_no, account_label, db_user, note FROM orders ORDER BY id;"
```

## 行为规则

连接与换号规则集中在 `webapp/pool.py`，对照规则在 `webapp/compare.py`：

| 规则 | 实现 |
| --- | --- |
| 最多两条连接，试连和对照也计入 | 两个 `Slot` 状态机；`probing`/`borrowed`/`reserved` 都视为占用 |
| 换号受理后有空名额先试连 | 调度线程（`_drive`）优先处理待试连的换号，再放行排队请求 |
| 已借到连接的事务照常提交 | 名额借出后不再参与调度，连接与账号标签绑定到借约结束 |
| 试连成功，排队/新来的入库用新账号 | 试连成功才改写 `current_account`，之后放行的请求都按它建连 |
| 试连失败报错，排队入库继续旧账号 | 失败只记录 `SwitchAttempt.error`，不改变 `current_account` |
| 换号受理后不阻塞页面 | `request_switch` 立即返回，页面轮询展示 `waiting → probing → succeeded/failed` |
| 对照两边共用同一份已提交快照 | 旧账号事务 `pg_export_snapshot()`，新账号事务 `SET TRANSACTION SNAPSHOT` 导入 |
| 对照按演练配置的角色查询 | `acquire(..., account=...)` 指定旧/新账号，不受 `current_account` 影响 |
| 两边都查成功才列差异 | 任一边失败只记录该侧账号与原因，不产出差异列表 |
| 同一时间只跑一轮对照 | `CompareRunner.request` 在上一轮未了结时抛 `CompareInProgress`（页面 409） |
| 对照等名额时不阻塞页面 | 对照在后台线程排队借名额，状态经 `/api/state` 轮询展示；挂起入库照常提交/回滚 |

“实际使用的账号”由事务里执行的 `SELECT current_user` 从服务端读取，而不是信任
页面上的标签；写入 `orders` 表的 `db_user` 也来自这个值。

## 本地开发（不用 Docker）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
createdb orders && psql -d orders -f db/init.sql
export OLD_DATABASE_URL=postgresql://order_old:oldpass@127.0.0.1:5432/orders
export CANDIDATE_DATABASE_URL=postgresql://order_new:newpass@127.0.0.1:5432/orders
export INVALID_DATABASE_URL=postgresql://order_new:wrongpass@127.0.0.1:5432/orders
flask --app webapp.app run --port 8080
```

测试（不依赖真实数据库，使用假连接）：

```bash
python3 -m unittest discover -s tests -v
```

## 目录

```
webapp/
  app.py         Flask 页面与 JSON API（状态、挂起/提交/回滚、换号、对照、重置）
  pool.py        两连接名额池 + 换号试连调度
  compare.py     订单对照：同一份已提交快照下按旧/新角色各查一遍订单号
  jobs.py        可挂起的入库事务
  config.py      环境变量与连接工厂
  templates/     页面
  static/        样式与轮询脚本
db/init.sql      表结构、两个角色与行级安全策略
tests/           连接池与对照单元测试
Dockerfile
docker-compose.yml
```

## 配置

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `OLD_DATABASE_URL` | `postgresql://order_old:oldpass@db:5432/orders` | 启动时的旧账号（对照的“旧账号”一侧） |
| `CANDIDATE_DATABASE_URL` | `postgresql://order_new:newpass@db:5432/orders` | 页面“填入有效配置”（对照的“新账号”一侧） |
| `INVALID_DATABASE_URL` | `postgresql://order_new:wrongpass@db:5432/orders` | 页面“填入无效配置” |
| `OLD_ACCOUNT_LABEL` / `CANDIDATE_ACCOUNT_LABEL` | 旧账号 / 新账号 | 展示名 |
| `DB_CONNECT_TIMEOUT` | `5` | 单次建连/试连超时（秒） |

应用以单 worker、多线程方式运行，演练状态保存在进程内；重启容器会回到初始状态。
