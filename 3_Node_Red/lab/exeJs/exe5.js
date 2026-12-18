const inputs = process.argv.slice(2).map(Number); // es. [12, 18, 5, 0]

let sum = 0;
let count = 0;
let min = Number.MAX_VALUE;
let max = Number.MIN_VALUE;

let i = 0;
while (i < inputs.length && inputs[i] !== 0) { // 0 ferma la sequenza
    const val = inputs[i];
    sum += val;
    count++;
    if (val < min) min = val;
    if (val > max) max = val;
    i++;
}

if (count > 0) {
    console.log("Avg:", sum / count, "Min:", min, "Max:", max);
} else {
    console.log("Nessun valore inserito.");
}