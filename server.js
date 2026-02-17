
let start = new Date()

let result = db.getSiblingDB("ford")["datats"].aggregate([
    { "$match" : { "ts" : { "$gte" : new Date("2024-01-01T12:00:00Z"),
                            "$lt" : new Date("2024-01-01T17:00:00Z") }}},

    // put points into buckets
    { "$group" : {
        "_id" : { "$dateTrunc" : { "date" : "$ts", "unit" : "millisecond", "binSize" : 1000 } },
        "bucket" : { "$push" : { "$concatArrays" : [ [ { "$toLong" : "$ts" } ], [ "$v" ] ] }}}},
                     
    { "$sort" : { "_id" : 1 }},

    // all buckets into one big list
    { "$group" : {
        "_id" : null,
        "buckets" : { "$push" : "$bucket" },
        "totalPoints" : { "$sum" : { "$size" : "$bucket" }},
        "totalBuckets" : { "$sum" : 1 },
        "firstBucket" : { "$first" : "$bucket" },
        "lastBucket" : { "$last" : "$bucket" }}},

    { "$set" : {
        // duplicate last bucket as a sentinel
        "buckets" : { "$concatArrays" : [ "$buckets", [ { "$last" : "$buckets" } ]]},
        "accuracy" : { "$divide" : [ "$totalBuckets", "$totalPoints" ] },
        "totalTime" : { "$subtract" : [
            { "$first" : { "$last" : "$lastBucket" }},
            { "$first" : { "$first" : "$firstBucket" }}]}}},

    { "$set" : {
        "pointsPerSecond" : { "$divide" : [ "$totalBuckets", "$totalTime" ] },
        "data" :

// returns all downsampled data in one array
{ "$reduce" : {
    "input" : { "$slice" : [ "$buckets", 3, 100000000 ] },
    "initialValue" : {
        "result" : [],
        "prevPoint" : [ // centroid of first bucket
            { "$avg" : { "$map" : { "input" : { "$first" : "$buckets" },
                                    "as" : "i",
                                    "in" : { "$first" : "$$i" }}}},
            { "$avg" : { "$map" : { "input" : { "$first" : "$buckets" },
                                    "as" : "i",
                                    "in" : { "$last" : "$$i" }}}} ],
        "currentBucket" : { "$arrayElemAt" : [ "$buckets", 1 ] },
        "nextBucket" : { "$arrayElemAt" : [ "$buckets", 2 ] } },
    "in" : {
        "result" : { "$concatArrays" : [ "$$value.result", [ "$$value.prevPoint" ] ] },
        "currentBucket" : "$$value.nextBucket",
        "nextBucket" : "$$this",
        "prevPoint" : {
            "$getField" : {
                "field" : "point",
                "input" : {
                    "$let" : {
                        "vars" : {
                            "prevPoint" : "$$value.prevPoint",
                            "currentBucket" : "$$value.currentBucket",
                            "nextPoint" : [ // centroid ( "$$value.nextBucket" ),
                                { "$avg" : { "$map" : { "input" : "$$value.nextBucket",
                                                        "in" : { "$first" : "$$this" }}}},
                                { "$avg" : { "$map" : { "input" : "$$value.nextBucket",
                                                        "in" : { "$last" : "$$this" }}}}
                            ]},
                        "in" :

// return point in current bucket with largest triangle
{ "$reduce" : {
    "initialValue" : { "point" : [], "area" : -1 },
    "in" : { "$cond" : [ { "$gt" : [ "$$this.area", "$$value.area" ]},
                         "$$this", "$$value" ]},
    "input" :
    
// compute triangles for all points in current bucket
{ "$let" : {
    "vars" : { "prevX" : { "$first" : "$$prevPoint" },
               "prevY" : { "$last" : "$$prevPoint" },
               "nextX" : { "$first" : "$$nextPoint" },
               "nextY" : { "$last" : "$$nextPoint" } },
    "in" : {
        "$map" : {
            "input" : "$$currentBucket",
            "in" : { "point" : "$$this",
                     "area" : {
                         "$let" : {
                             "vars" : { "currentX" : { "$first" : "$$this" },
                                        "currentY" : { "$last" : "$$this" } },
                             "in" : { "$multiply" : [
                                 0.5,
                                 { "$abs" : { "$add" : [
                                     { "$multiply" : [
                                         "$$prevX",
                                         { "$subtract" : [ "$$currentY", "$$nextY" ]}]},
                                     { "$multiply" : [
                                         "$$currentX",
                                         { "$subtract" : [ "$$nextY", "$$prevY" ]}]},
                                     { "$multiply" : [
                                         "$$nextX",
                                         { "$subtract" : [ "$$prevY", "$$currentY" ]}]}]}}]}}}}}}}}}}}}}}}}}}},
                                 
// attach last two data points to result array
    { "$set" : {
        "result" : { "$concatArrays" : [
            "$data.result",
            [ "$data.prevPoint" ],
            [ [ { "$toLong" : { "$avg" : { "$map" : { "input" : { "$last" : "$buckets" },
                                                      "in" : { "$first" : "$$this" }}}}},
                { "$avg" : { "$map" : { "input" : { "$last" : "$buckets" },
                                        "in" : { "$last" : "$$this" }}}}]]]}}}]).toArray()[0]

print ("execution time: " + (new Date() - start))

// print ("totalPoints: " + result["totalPoints"])
// print ("totalBuckets: " + result["totalBuckets"])
// print ("totalTime: " + result["totalTime"])
// print ("pointsPerSecond: " + result["pointsPerSecond"])
// print ("accuracy: " + result["accuracy"])

print(result["data"]["result"].length)
