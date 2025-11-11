#####################################################################################
# Import the datasets from data.py                                                  #
from data import food_data                                                          #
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
# We will use the food_data list from data.py as testing data sources               #
# testing data sources.                                                             #
#                                                                                   #
flow = Dataflow("inventory-management")                                             #
orders = op.input("orders", flow, TestingSource(food_data))                         #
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
# Do not change this portion. This is used to print your answer.               #
# You can comment out this portion if you have not finished your               #
# solution for this question and need to run your program for intermediate     #
# testing.                                                                     #
op.output("out", answer, StdOutSink())                                         #
#                                                                              #
################################################################################
