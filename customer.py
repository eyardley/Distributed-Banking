import grpc
import branch_pb2
import branch_pb2_grpc
import time
import multiprocessing
from multiprocessing import Process
import json
import sys


class Customer:
    def __init__(self, id, events):
        self.id = id
        self.url = 'localhost:' + str(50050 + id)
        self.name = 'Customer ' + str(id)
        self.events = events

    # Entry point for the customer to run all of their events.
    def run(self):
        # The transaction list is used to keep track of all of the events that
        # were run by the customer and the results of those events.
        
        # The transaction lists are collected from each customer in main.py
        # and used to generate the output file.
        
        # transactions is shared by all of the events for a customer
        # uses a manager to handle sychronization
        # Reference: https://blog.ruanbekker.com/blog/2019/02/19/sharing-global-variables-in-python-using-multiprocessing/
        manager = multiprocessing.Manager()
        self.transactions = manager.list()
        
        # event_processes is used to keep track of all of the running processes
        # so they can later be joined.
        self.event_processes = list()
        for event in self.events:
            process = Event()
            # Set all of the properties needed for the event to run.
            process.set_name(self.name)
            process.set_url(self.url)
            process.set_money(event.get('money', 0))
            process.set_interface(event.get('interface', 'unknown'))
            process.set_transactions(self.transactions)
            
            self.event_processes.append(process)
            process.start()


    # Calls join on all of the running event processes that belong to the customer.
    def join(self):
        for process in self.event_processes:
            process.join()


    # returns the list of the completed transactions for the output file.
    def get_transactions(self):
        return {
            "id": self.id,
            "recv": str(self.transactions)
        }


# Was inspired to use a class for events that inherits from Process from the following resource.
# Also used this resource to learn about python processes in general
# https://zetcode.com/python/multiprocessing/
class Event(Process):
    def set_name(self, name):
        self.name = name
    
    def set_url(self, url):
        self.url = url

    def set_money(self, money):
        self.money = money

    def set_interface(self, interface):
        self.interface = interface

    def set_transactions(self, transactions):
        self.transactions = transactions

    def run(self):
        try:
            # Create the stub to access the branch corresponding to the customer id
            with grpc.insecure_channel(self.url) as channel:
                stub = branch_pb2_grpc.BranchStub(channel)

                # Assume the worst.
                result = 'failure'
                transaction = {
                    'interface': self.interface
                }

                # send the message to the branch based on the interface
                if self.interface == 'query':
                    # Sleep on query events to give the other events time to run
                    # and propagate to the other branches.
                    time.sleep(1)
                    print(f'{self.name}: Sending query request')
                    response = stub.Query(branch_pb2.Amount(money=self.money))
                    result = response.result
                    transaction['money'] = response.balance
                
                elif self.interface == 'deposit':
                    print(f'{self.name}: Sending deposit request - money: {self.money}')
                    response = stub.Deposit(branch_pb2.Amount(money=self.money))
                    result = response.result
                
                elif self.interface == 'withdraw':
                    print(f'{self.name}: Sending withdraw request - money: {self.money}')
                    response = stub.Withdraw(branch_pb2.Amount(money=self.money))
                    result = response.result
                
                else:
                    print(f'{self.name}: Error: unknown event interface: {self.interface}')

                transaction['result'] = result
                self.transactions.append(transaction)
        
        except Exception as e:
            print(f'{self.name}: Error occurred while processing event: {self.interface}')


# builder function used both in main.py and customer.py.
# the process object is the customer json object 
def build_customer(process):
    id = process.get('id', 1)
    events = process.get('events', [{ "id": 1, "interface":"query", "money": 400 }])
    return Customer(id, events)


if __name__ == "__main__":
    process = {}
    
    if len(sys.argv) == 3:
        option = sys.argv[1]
        value = sys.argv[2]
        
        # parse the command line args based on the option passed, either f or j
        # if parsing fails, will run a default customer process.
        try:
            if option == 'f':
                with open(value) as file:
                    process = json.load(file)
            elif option == 'j':
                process = json.loads(value)
        except Exception as e:
            print('Unable to parse json.')

    customer = build_customer(process)
    customer.run()
    customer.join()
    
    print()
    print('Results:')
    print(customer.get_transactions())