
# Distributed Event Ticket Booking System

## SCS2314 – Middleware Architecture

### Project Overview

A fault-tolerant distributed event ticket booking system designed
to maintain reliable and consistent ticket reservations during
node failures, clock drift, concurrent requests and network
partitions.

The system uses a replicated cluster of five server nodes to
prevent duplicate bookings and maintain data consistency while
handling failures and recovering failed nodes.

## Project Objectives

- Prevent double booking of event tickets.
- Maintain correct event ordering across distributed nodes.
- Elect a new leader when the current leader fails.
- Maintain consistency across replicated server nodes.
- Detect node failures and support automatic failover.
- Recover failed nodes and synchronize their data.
- Evaluate system performance under injected faults.

## Team Members

| Name | Index Number | Email | Responsibility |
|---|---|---|---|
| Adithya | TBD | TBD | Replication and Consistency |
| Senitha | TBD | TBD | Consensus |
| Sadila | TBD | TBD | Fault Tolerance |
| Thehara | TBD | TBD | Time and Ordering |

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.12 | Core system implementation |
| FastAPI | Backend and REST API development |
| REST API | Network communication between nodes |
| SQLite | Persistent data storage |
| Docker | Containerization of server nodes |
| Docker Compose | Running the distributed cluster |
| Pytest | Automated testing |
| Git and GitHub | Version control and collaboration |
| Visual Studio Code | Development environment |

## System Architecture

The system follows a client-server architecture consisting of:

- Five distributed server nodes.
- One elected leader and four followers during normal operation.
- Majority quorum of three nodes.
- REST-based communication between server nodes.
- Persistent local storage using SQLite.
- Concurrent clients sending ticket booking requests.
- Fault-injection mechanisms for testing system reliability.

## Core Mechanisms

### 1. Time and Ordering – Thehara

- Logical clock implementation.
- Distributed event ordering.
- Handling clock skew.
- Measuring ordering errors and overhead.

### 2. Consensus – Senitha

- Raft-style leader election.
- Agreement between distributed nodes.
- Majority-based decision-making.
- Leader replacement after failures.
- Protection of committed decisions.

### 3. Fault Tolerance – Sadila

- Heartbeat-based failure detection.
- Node timeout management.
- Automatic failover.
- Failed-node recovery.
- Network partition and fault-injection testing.

### 4. Replication and Consistency – Adithya

- Data replication across server nodes.
- Maintaining consistent booking records.
- Handling concurrent booking requests.
- Preventing duplicate ticket reservations.
- Synchronizing recovered nodes.

## Project Structure

    Fault-Tolerant-Distributed-System/
    |
    |-- src/
    |   |-- time_ordering/
    |   |-- consensus/
    |   |-- fault_tolerance/
    |   |-- replication/
    |   |-- common/
    |
    |-- client/
    |-- config/
    |-- scripts/
    |-- tests/
    |-- docs/
    |-- .gitignore
    |-- README.md

## Development Branches

| Branch | Assigned Member |
|---|---|
| main | Integrated system |
| feature/time-ordering | Thehara |
| feature/consensus | Senitha |
| feature/fault-tolerance | Sadila |
| feature/replication | Adithya |

## Development Workflow

1. Clone the repository.
2. Switch to the assigned development branch.
3. Implement and test the assigned mechanism.
4. Commit changes with meaningful commit messages.
5. Push changes to GitHub.
6. Create a pull request for code review.
7. Integrate tested changes into the main branch.

## Fault-Injection Testing

The system will be evaluated using the following scenarios:

- Leader failure during active ticket bookings.
- Majority and minority network partitions.
- Clock skew on an individual server node.
- Restart and recovery of a failed node.
- Concurrent conflicting ticket booking requests.
- Delayed or dropped network messages.

## Evaluation Metrics

- Failure detection time.
- Leader election time.
- Failover time.
- Node recovery time.
- Request success and failure rates.
- Lost or duplicated booking records.
- Event ordering errors.
- Replication and consistency overhead.

## Installation and Setup

### Planned Prerequisites

- Python 3.12
- Git
- Docker
- Docker Compose

Complete installation and execution instructions will be added
after the initial system implementation.

## Project Status

- [x] Project domain selection
- [x] Technology stack selection
- [x] Group role allocation
- [x] GitHub repository creation
- [x] Initial folder structure
- [x] Development branch creation
- [ ] System architecture and interface design
- [ ] Base distributed system implementation
- [ ] Time and ordering implementation
- [ ] Consensus implementation
- [ ] Fault tolerance implementation
- [ ] Replication and consistency implementation
- [ ] System integration
- [ ] Fault-injection testing
- [ ] Performance evaluation
- [ ] Final report
- [ ] Demonstration video
- [ ] Viva preparation

## Submission Details

Submission deadline: 15 January 2027, 12:00 AM

GitHub Repository:
https://github.com/Adithya-SDK/Fault-Tolerant-Distributed-System

YouTube Demonstration Video: To be added.

## Academic Information

Module: SCS2314 – Middleware Architecture

Assignment: Building a Fault-Tolerant Distributed System

Academic Year: 2026/2027
