# 台股分析系統

本機與雲端皆可執行的台股 K 線與先行指標分析網頁工具，支援桌機與手機瀏覽（RWD）。

## 本機啟動
雙擊 `start-proxy.bat` 或執行：
```bash
python server_with_proxy.py
```

## 免費雲端部署（GitHub + Render）
1. 在 GitHub 建立一個新的 Repository（公開或私有皆可），將本資料夾推上 GitHub。
2. 前往 [Render](https://render.com) 以 GitHub 帳號登入。
3. 點選 **New +** → **Blueprint**（會自動讀取 `render.yaml`，選好新加坡節點、Python 3.12、免費方案與 `TZ=Asia/Taipei`），選擇剛剛的 Repository → **Apply**。
4. 等待約 1～2 分鐘建置完成後，即可取得 `https://tw-stock-analysis.onrender.com`（或自訂名稱）HTTPS 網址，用手機直接開啟並可「加入主畫面」當 App 使用。
