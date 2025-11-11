#####################################################################################
# Import the datasets from data.py                                                  #
from data import banking_data, DepositEvent, WithdrawEvent                          #
from bytewax.testing import TestingSource                                           #
from bytewax.connectors.stdio import StdOutSink                                     #
from bytewax.dataflow import Dataflow                                               #
import bytewax.operators as op                                                      #
#####################################################################################

#####################################################################################
# Your imports go here                                                              #

#####################################################################################

#####################################################################################
#                                                                                   #
# We will use the banking_data list from data.py as testing data sources            #
# testing data sources.                                                             #
#                                                                                   #
flow = Dataflow("banking")                                                          #
events = op.input("subscriber_input", flow, TestingSource(banking_data))            #
#                                                                                   #
#####################################################################################

################## Begin writing your code here onwards. ############################

# your code here...

# s_value = ( user_id , amount) 
def update_balance(state, event):
    if state is None:
        state = 0

    user = getattr(event, "user_id")
    amount = getattr(event, "amount")
    
    if isinstance(event, WithdrawEvent):
        if amount > state:
            # Not valid event
            return state, None
        new_balance = state - amount
        return (user, new_balance)

    new_balance = state + amount
    return (user, new_balance)

keyed_events = op.key_on('keyed_stream', events, lambda x: getattr(x, "user_id"))

filtered_events = op.filter('filter_neg', keyed_events, lambda x: getattr(x[1], "amount") > 0)
balance_update = op.stateful_map('update_balance', filtered_events, update_balance)
filter_invalid_events = op.filter('filter_invalid_events', balance_update, lambda x: x[1] is not None)

# replace ... with your answer
answer = filter_invalid_events



#                                                                                   #
# The final node in your dataflow should be called answer, as seen above. The       #
# answer variable is what we later use to format and print output nicely.           #
#####################################################################################

#####################################################################################
#                                                                                   #
# Do not change this portion. This is used to print your answer.                    #
# You can comment out this portion if you have not finished your                    #
# solution for this question and need to run your program for intermediate          #
# testing.                                                                          #
op.output("out", answer, StdOutSink())                                              #
#                                                                                   #
#####################################################################################
