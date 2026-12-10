This is a factory floor Traffic & Bay Interlock System that simulates real-time traffic and handles them both automatically & manually via operators. This project is done using React.js as frontend, Java as backend and SQLite as database.

###################### Design Decisions and Tech Stack ##########################

Since this is a demo project and should be done within 6 hours I have chosen Vanilla JAVA as my backend because I can easily use JDK's built-in HTTPServer and it can be tested without any kind of HTTP or a browser just by using JUnit tests. The Domain Layer is fully decoupled and does not depend on any packages. I used React.js and TypeScript for quick front-end which can showcase live states. I made a Single Page Webapp and did not use any routing. My decision was manually dynamic routing is difficult in Vanilla Java. I also used SQLite because it can store inside a DB file without requiring any external resources.

##################### Architecture & Concurrency Strategy ########################

#The Architecture Follows a Domain Engine which is a State Machine that is Framework-agnostic decoupled standalone system which follows business logic of the intersection rules, scheduling and safety invariants. This is testable via Unit Testing (JUnit to be specific) and does not require any kind of HTTP or a browser.

#The persistent layer is done by SQLite because I also wanted this to be not dependable on external resources or hosts.

#There is a PLC in Infra folder which handles the physical PLC logics.

#The application layer is the orchestrator which receives an event and opens a thread according to the case. It only opens one thread per junction and does not allow more than one thread per junction at a time to handle both the concurrency and race conditions.

#The HTTP layer receives the JSON response from the front end and parses it into JAVA objects and sends it to the application layer.

#Only one Thread is allocated per Junction. All operations have to be done by that thread. It is how the concurrency is handled.

############################## Scheduling & State Machine ###############################

#The scheduling logic and formula is stated inside the domain engine which allows North <-> South Movement and
East <-> West Movement but not any other rule. I added that every vehicle requires 2 seconds to pass each green light and 5 seconds delay for yellow then all red then the desired green.

#The score for each non-active approach is:
score = (2.0 _ queueSize) + priorityWeight + (0.1 _ waitSeconds) + starvationBoost

#Each vehicle is also weighted giving emergency vehicles more priority by giving their priority weight to 100 while keeping others low.

#The highest scoring wins. If there is more weight on one side even though there are no emergency vehicles that side will still open until the score balances.

#########################################Crash Recovery Protocol###############

#All junctions are loaded from the database and immediately forced into DEGRADED mode.

#The system immediately sends the last known desired state to the controller.

#The junction will only resume its normal automatic/manual cycle once the controller replies with an ACK, confirming that the physical lights match our saved desired state.

####################################Assumptions and Next Steps###################3

#Traffic Flow: While green, the front vehicle auto-clears every 2 seconds.

#Out-of-Order Events: Handled by tracking last_sequence_no per vehicle; older sequences are logged as STALE and ignored.

#Scaling Limits: The single-thread actor model protects one server instance. To scale to multiple backend instances, we would need to transition to database row-locking or an event broker (like Kafka).

#Frontend Limitations: The React UI polls the backend every 1 second. In production, this would be swapped for WebSockets or Server-Sent Events (SSE) to reduce HTTP overhead.

#Future Features: MQTT for telemetry ingestion, and Spring Boot for dependency injection.

##############################AI / Tool Usage###################333

#I used IntelliJ IDEA for the development process.

#Git for version control system.

#I used different AI tools including Claude and DeepSeek to write the boilerplate code. Since I did not have enough time to make a system this big I understood the business logic and limitations and focused on which tasks are important.

#I instructed the agents about the business logic and checked if they responded correctly and internalized the inner workings.

##I also tested the AI-generated logic against my own understanding through various tests and debugging sessions. I identified and resolved several issues, particularly around concurrency and race condition handling using a single-thread-per-junction approach, enforcing the 2-second vehicle clearance rule, and ensuring the Domain Engine remained fully decoupled and could operate independently. I also worked on debugging and validating several other aspects of the system.
