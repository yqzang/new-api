import fs from 'node:fs/promises'
import path from 'node:path'
const LOCALES_DIR = path.resolve('src/i18n/locales')
const newKeys = {"en": {"Max running input characters (0 = unlimited)": "Max running input characters (0 = unlimited)"}, "zh": {"Max running input characters (0 = unlimited)": "运行中输入字符总上限（0 为不限）"}, "zh-TW": {"Max running input characters (0 = unlimited)": "執行中輸入字元總上限（0 為不限）"}, "fr": {"Max running input characters (0 = unlimited)": "Caractères en cours max. (0 = illimité)"}, "ja": {"Max running input characters (0 = unlimited)": "実行中の入力文字数上限（0 = 無制限）"}, "ru": {"Max running input characters (0 = unlimited)": "Лимит входных символов в работе (0 = без лимита)"}, "vi": {"Max running input characters (0 = unlimited)": "Giới hạn ký tự đầu vào đang chạy (0 = không giới hạn)"}}
for (const [locale, trans] of Object.entries(newKeys)) {
 const file = path.join(LOCALES_DIR, `${locale}.json`)
 const data = JSON.parse(await fs.readFile(file, 'utf8'))
 Object.assign(data.translation, trans)
 data.translation = Object.fromEntries(Object.entries(data.translation).sort(([a], [b]) => a.localeCompare(b)))
 await fs.writeFile(file, JSON.stringify(data, null, 2) + '\n')
}
