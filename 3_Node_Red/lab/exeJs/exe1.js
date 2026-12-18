const input = process.argv[2] || "2026-11-2";
const [year, month, day] = input.split("-").map(Number);

const today = new Date();
const tYear = today.getFullYear();
const tMonth = today.getMonth() + 1;
const tDay = today.getDate();

let y = tYear - year;
let m = tMonth - month;
let d = tDay - day;

y = y * 365;
m = m * 30;
d = d + m + y;

console.log("giorni: " + d)
