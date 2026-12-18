const n = process.argv[2] || 5;

showPrimes(n)

function showPrimes(n) {
    const res = [];
    let p
    for(let i = 2; i <= n; i++){
    p = primo(i, i)
    if(p){
        res.push(i);
    }
}

console.log(res);
}

function primo(num, div){
    if(num%div === 0) {
        if(div == 1) return true;
        else if(div === num) return primo(num, --div);
        else return false;
    }
    else return primo(num, --div);
}