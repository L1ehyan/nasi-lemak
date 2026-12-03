# Nasi Lemak-webgame

線上多人卡牌遊戲：https://nasilemak-webgame.online

## 資料夾怎麼放

```
nasi-lemak/
├─ server.js            伺服器（只有一個檔案，不用裝套件）
├─ package.json         Render 啟動用
├─ package-lock.json
├─ render.yaml          Render 設定（方案：Starter）
├─ README.md            這份說明
└─ public/
   ├─ index.html        遊戲網頁（所有畫面都在這一個檔案）
   └─ c/                圖片、頭像、音樂
```

## 更新遊戲時只會動兩個檔案

| 檔案 | 放在哪裡 |
|---|---|
| `index.html` | `public/` 裡面，取代舊的 |
| `server.js` | 最外面，取代舊的 |

**根目錄不要再放 `index.html`。** 網站只讀 `public/index.html`，放在外面的那份不會生效。

GitHub 上傳方式：Add file → Upload files，把檔案拖進去，同名檔案會直接覆蓋，按 Commit changes，Render 會自動重新部署。

## Render

- 方案：Starter（$7 / 月，0.5 CPU、512 MB）
- Build Command：`echo no build needed`
- Start Command：`node server.js`
- 環境變數（Settings → Environment）放 Google 登入、Upstash、Discord 等設定，不要寫進程式碼。
