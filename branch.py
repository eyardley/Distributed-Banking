import grpc
import branch_pb2
import branch_pb2_grpc
from concurrent import futures
import sys
import json

class Branch(branch_pb2_grpc.BranchServicer):

    def __init__(self, id, balance, branches):        
        self.id = id
        self.name = 'Branch ' + str(id)
        # Use id for port number.
        self.port = '[::]:' + str(50050 + id)
        self.balance = balance
        # Contains the ids of the other branches. Can include its own id.
        self.branches = branches


    # For converting the ids in the branches list into a url
    def id_to_url(self, id):
        return 'localhost:' + str(50050 + id)


    def Query(self, request, context):
        print(f'{self.name}: received query request')
        return branch_pb2.Status(result='success', balance=self.balance)


    def Deposit(self, request, context):
        print(f'{self.name}: received deposit request - money: {request.money}')
        # Update the balance
        self.balance += request.money

        print(f'{self.name}: propagating deposit request')
        # Propagate the deposit to all of the other branches
        for branch in self.branches:
            if branch != self.id: # ignore yourself
                url = self.id_to_url(branch)
                # Set up the channel and stub to communicate with the other branch
                try:
                    with grpc.insecure_channel(url) as channel:
                        stub = branch_pb2_grpc.BranchStub(channel)
                        stub.Propogate_Deposit(branch_pb2.Amount(money=request.money))
                except Exception as e:
                    print(f'{self.name}: unable to connect to branch at {url}')

        return branch_pb2.Status(result='success', balance=self.balance)


    def Withdraw(self, request, context):
        print(f'{self.name}: received withdraw request - money: {request.money}')
        # Update the balance
        self.balance -= request.money

        print(f'{self.name}: propagating withdraw request')
        # Propagate the withdraw to all of the other branches
        for branch in self.branches:
            if branch != self.id: # ignore yourself
                url = self.id_to_url(branch)
                # Set up the channel and stub to communicate with the other branch.
                # Gracefully handle if the branch cannot be reached.
                try:
                    with grpc.insecure_channel(url) as channel:
                        stub = branch_pb2_grpc.BranchStub(channel)
                        response = stub.Propogate_Withdraw(branch_pb2.Amount(money=request.money))
                except Exception as e:
                    print(f'{self.name}: unable to connect to branch at {url}')

        return branch_pb2.Status(result='success', balance=self.balance)


    def Propogate_Withdraw(self, request, context):
        print(f'{self.name}: received propagate withdraw request - money: {request.money}')
        # Update the balance
        self.balance -= request.money
        return branch_pb2.Status(result='success', balance=self.balance)


    def Propogate_Deposit(self, request, context):
        print(f'{self.name}: received propagate deposit request - money: {request.money}')
        # Update the balance
        self.balance += request.money
        return branch_pb2.Status(result='success', balance=self.balance)


    # Starting point for the branch server.
    # Based on the greeter server code from the grpc quickstart
    # https://github.com/grpc/grpc/blob/master/examples/python/helloworld/greeter_server.py
    def serve(self):
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        branch_pb2_grpc.add_BranchServicer_to_server(self, server)
        server.add_insecure_port(self.port)
        server.start()
        # Want to wait when branch.py is run from the terminal, but a little
        # awkward when running from main.py.
        server.wait_for_termination()


# builder function used both in main.py and branch.py.
# the process object is the branch json object 
def build_branch(process, other_branches):
    id = process.get('id', 1)
    balance = process.get('balance', 400)
    return Branch(id, balance, other_branches)


if __name__ == "__main__":
    process = {}
    other_branches = list()
    
    if len(sys.argv) == 4:
        option = sys.argv[1]
        value = sys.argv[2]
        
        # parse the command line args based on the option passed, either f or j
        # if parsing fails, will run a default branch process.
        try:
            other_branches = json.loads(sys.argv[3])
            if option == 'f':
                with open(value) as file:
                    process = json.load(file)
            elif option == 'j':
                process = json.loads(value)
        except Exception as e:
            print('Unable to parse json.')

    branch = build_branch(process, other_branches)
    branch.serve()