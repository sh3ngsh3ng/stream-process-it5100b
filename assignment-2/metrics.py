#####################################################################################
# Import the datasets from data.py                                                  #
from data import subscriber_data, viewership_data                                   #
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
# We will use the subscriber_data and viewership_data lists from data.py as         #
# testing data sources.                                                             #
#                                                                                   #
flow = Dataflow("metrics")                                                          #
subscriber_in = op.input("subscriber_input", flow, TestingSource(subscriber_data))  #
viewership_in = op.input("viewership_input", flow, TestingSource(viewership_data))  #
#                                                                                   #
#####################################################################################


################## Begin writing your code here onwards. ############################

# your code here...

# replace ... with your answer
answer = ...

#                                                                              #
# The final node in your dataflow should be called answer, as seen above. The  #
# answer variable is what we later use to format and print output nicely.      #
################################################################################


################################################################################
#                                                                              #
# Do not change this portion. This is used to format and print your answer     #
# stream nicely. You can comment out this portion if you have not finished your#
# solution for this question and need to run your program for intermediate     #
# testing.                                                                     #
def show_answer(e):                                                            #
    k, (d, t) = e                                                              #
    return f'{k}: {t.strftime("%d %b %Y")} => {d}'                             #
formatted = op.map("formatted", answer, show_answer)                           #
op.output("out", formatted, StdOutSink())                                      #
#                                                                              #
################################################################################
