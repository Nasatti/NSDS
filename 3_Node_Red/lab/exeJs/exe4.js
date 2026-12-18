class address{
    constructor(name, street, civic, zip){
        this.name = name;
        this.street = street;
        this.civic = civic;
        this.zip = zip;
    }

    showInfo(){
        console.log("name: " + this.name + " street: " + street + " civic: " + civic + " zip: " + zip)
    }
}

const name = process.argv[2];
const street = process.argv[3];
const civic = process.argv[4];
const zip = process.argv[5];

if(name === undefined || street === undefined || civic === undefined || zip === undefined){
    console.log("mancano parametri");
    return 0;
}
else{
    const a = new address(name, street, civic, zip);
    a.showInfo();
}