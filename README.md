Requirements:

1) Download Docker Desktop
2) Have virtual machine support turned ON in your computer (if not on already, will require a restart)

Instructions to Run:

1) Download/copy/clone code to IDE of choice
2) Ensure Maven is version 25
3) Open Docker Desktop
4) Open a new terminal window and run docker run -d --name kafka -p 9092:9092 apache/kafka:latest
5) Now, run the main java file
6) Terminal should now be connected to the localhost, open a SECOND new terminal and run Invoke-RestMethod -Method Post -Uri "http://localhost:8080/books?title=Dune&priority=true" (this sends a search request)
7) Terminal should print result - DONE!

*In order to look for a different book, change the title in the URL request

*Stop all running systems after comletion

Run: docker stop kafka & docker rm -f kafka in the terminal that initially ran the startup command
Close both Terminals
Stop Java code execution

Done!

- Junit tests do NOT need the code to be running, they are made to work offline
