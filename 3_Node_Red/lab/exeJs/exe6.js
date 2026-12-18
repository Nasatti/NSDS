function isPrime(h) {
    for (let d = 2; d < h; d++) {
        if (h % d === 0) return false;
    }
    return h >= 2;
}

function getPrimesUpTo(k) {
    const primes = [];
    for (let i = 2; i <= k; i++) {
        if (isPrime(i)) primes.push(i);
    }
    return primes;
}

const n = Number(process.argv[2] || 7);
const result = [];

for (let k = 2; k <= n; k++) {
    result.push({
        k: k,
        primes: getPrimesUpTo(k)
    });
}

console.log(result);