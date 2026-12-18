# Evaluation lab - Node-RED

## Group number: 29

## Group members

- Passoni Gabriele 
- Riva Matteo
- Tarantino Francesco

## Description of message flows
When a Telegram message arrives, we start by parsing it to verify whether the input format is correct ([milan|rome] [forecast|wind] [1 day|2 days]). If it is not, the flow replies with an error message. On the contrary, the function sends the request to the appropriate OpenWeather node (one is set to Milan, the other to Rome). Once the answer is received, a filter function selects the correct output data based on the input parameters and manages to track the count of the different requests types. Then, the Text node formats the final output, which is send to the user through the Telegram Sender node.
Parallely, an Injection node (which triggers automatically every minute) triggers a function that writes the current counters to a log.txt file (overwritten every time) and reset them to zero.


## Extensions
None (other than the ones saw in the labs)

## Bot URL
t.me/rednodeevalbot

## Bot Key
6457666123:AAG6jGgHywxcW7PgUr5Y7L8razOeM1og9L8
