#!/usr/bin/env python3
import sys

from A1.t1f.mapper4_One import Taxi_stored

# //<taxi_id> <trip_charges>
# 132        15
# 342        32
# 773        44

# calculate the average trip charges per taxi_id

# Code analysis:
Wrong, reducer should atleast get [id, charge, 1] to reduce properly
it should be:
print(f'{fields[0]}\t{fields[1]}\t1')
        
# My logic: 
my_list = []
# mapper :
for line in sys.stdin:
    fields = line.split('\t')
    # without in-map combining:
    # my_list.append(fields[0] + ' ' + fields[1] + ' ' + '1')
    
# with in-map combining:
    # assume it's not found in the list
    flag = False
    # follow the index in my_list
    i = 0
    # search in my_list
    for x in my_list:
        item = x.split(" ")
        Taxi_stored_id = item[0]
        ttl_charge = item[1]
        ttl_count = item[2]
        if fields[0] == Taxi_stored_id:
            # found
            flag = True
            # update charge and count, convert front string to number
            ttl_charge = float(ttl_charge) + float(fields[1])
            ttl_count = int(ttl_count) + 1
            # put them back
            my_list[i] = Taxi_stored_id + " " + str(ttl_charge) + " " + str(ttl_count)
            # stop searching
            break
        # update the index if it's not this one
        i = i + 1
    if not flag:
        # append new id and infomation if not found
        my_list.append(fields[0] + " " + fields[1] + " " + "1")
        
        
# emit my_list:
for x in my_list:
    item = x.split(" ")
    print('%s\t%f\t%d' % (item[0], float(item[1]), int(item[2])))


# reducer:

for line in sys.stdin:
    # read the line
    Taxi, charge, count = line.split('\t')
    
    # if the taxi_id did not change continue adding
    if current_Taxi == Taxi:
        ttl_count += count
        ttl_charge += charge
        
    else: 
        # if change, emit the info
        if current_Taxi:
            avg_charge = ttl_charge/ttl_count

            print('%s\t%f' % (current_Taxi, avg_charge))

        # after emitting, update current_Taxi information
        # and start a new counting
        current_Taxi = Taxi
        ttl_count = count
        ttl_charge = charge

# this is for the last taxi_id
if current_Taxi and ttl_count > 0:
    avg_charge = ttl_charge/ttl_count

    print('%s\t%f' % (current_Taxi, avg_charge))
    
    Tackling big data problems requires exploring a cluster of machines. Shifting computation to where the data lives is sometimes be impractical.
    give examples of situations where this might occur.
    If this happens, what is the solution discussed , and what do you need to do ?


What is the output of Mappers?
<neighbourID, new_distance> and <nodeID, adjacency_list>

What is the key used for shuffling? nodeID
What is the key used for sorting?nodeID

What is the input of each reducer?  <nodeID, [distance values, adjacency list]>





