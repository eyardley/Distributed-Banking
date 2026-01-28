from multiprocessing import Process
import time
from branch import build_branch
from customer import build_customer
import json
import sys


# Typically do not love global vars, but they are only used in this file.
# branches and customers are used to keep track of the corresponding objects
branches = list()
customers = list()
# branch ids pre-processes the input to get a list of all of the branch ids.
# each branch will get a reference to the list.
branch_ids = set()


# parses the json file that contains the branch and customer processes
def parse_input_file(filename):
    try:
        with open(filename) as file:
            processes = json.load(file)

        # Create a set of all of the branch ids
        # this set will be passed to each branch through the constructor
        # and will be used for the branches to communicate with each other.
        for process in processes:
            if process.get('type') == 'branch':
                branch_ids.add(process.get('id'))

        # Build the customer and branches. Based on the type of the process
        # customers and branches are stored in the global lists.
        for process in processes:
            if process.get('type') == 'customer':
                customers.append(build_customer(process))
            elif process.get('type') == 'branch':
                branches.append(build_branch(process, branch_ids))
            else:
                print(f'Error: Invalid Process: {process}')

    except Exception as e:
        print(f'could not process input file {filename}')
    

def process_transactions():
    # Start the branch processes
    processes = list()
    for branch in branches:
        bp = Process(target=branch.serve)
        processes.append(bp)
        bp.start()

    # Give the branch processes a moment to start up before
    # running the customer events.
    time.sleep(1)

    # start the events for each customer
    for customer in customers:
        customer.run()

    # wait for all of the customer event processes to finish
    for customer in customers:
        customer.join()
    
    # collect the list of all of reported transactions and their results
    # from the customers
    customer_transactions = []
    for customer in customers:
        customer_transactions.append(customer.get_transactions())

    # write the transaction list to the output file, as well as the terminal.
    print()
    print('Results:')
    with open('output.txt', 'w') as output_file:
        for transaction in customer_transactions:
            output_file.write(str(transaction) + '\n')
            print(transaction)


    for process in processes:
        process.join()


if __name__ == '__main__':    
    # default filename, included with the source if main is ran with no arguments.
    filename = 'input.json'

    if len(sys.argv) == 2:
        filename = sys.argv[1]
    
    parse_input_file(filename)
    process_transactions()