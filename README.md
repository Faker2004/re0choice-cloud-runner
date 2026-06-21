# RE0choice Cloud Runner

公开仓，仅放 OKX 云端 K 线更新脚本 + GitHub Actions 定时任务。

- 每小时从 OKX 拉取连续 25 根已收盘 1h K 线
- 生成 `data.json` 后推送到 [re0choice-cloud-data](https://github.com/Faker2004/re0choice-cloud-data)
- 手机 App 拉取公开仓 Raw URL，本仓不存数据文件

## 手动触发

GitHub → Actions → **OKX Kline Update** → Run workflow

## 本地测试

```bash
pip install -r requirements.txt
curl -fsSL "https://raw.githubusercontent.com/Faker2004/re0choice-cloud-data/main/data.json" -o data.json
python update_okx.py
```
