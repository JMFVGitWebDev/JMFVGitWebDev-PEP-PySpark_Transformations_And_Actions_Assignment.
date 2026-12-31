#First, I import the necessary items for initiating my Spark session which occurs below.
from pyspark import SparkContext, SparkConf

#Next, I create a Spark configuration object, including telling Spark to run locally and naming my Spark application.
conf = SparkConf().setMaster("local[*]").setAppName("PySparkTransformationsAndActionsAssignment")
#Here, I create the variable ("sc") used to generate and handle RDD's (Resilient Distributed Datasets), including passing into it the configuration settings established in the line directly above ("conf") into the Spark context initialization.
sc = SparkContext(conf=conf)

#Here, I create a Python list of values as specified in the instructions to serve as the raw data for my first RDD.
data = [15, 22, 35, 42, 60, 18, 27, 19, 75, 29]
#Now, I create the RDD by using the aforementioned "sc" variable to distribute the data from the above list across multiple nodes, also known as "parallelizing" as the function used below indicates.
MinorAdultSeniorDataRDD = sc.parallelize(data)

#Here I am defining a function which will be called below that sorts out how to label each number as one of "Minor", "Adult", or "Senior" as per the instructions given.
def group_ages(number):

    #By definition, a minor is anyone under the age of 18.
    if number < 18:
        return "Minor"

    #Adults are anyone at least 18 years old but for the purposes of this part of the assignment shall be labeled as anyone also under the age of 65.
    elif (number >= 18 and number < 65):
        return "Adult"

    #Anyone over or equal to the age of 65 belongs to a specific group of adults known as "seniors".
    else:
        return "Senior"

#Create a new RDD based on the original one that will instead display these labels relative to each age in the original numerical data.
MinorAdultSeniorDataRDD_Transformed = MinorAdultSeniorDataRDD.map(group_ages) #as noted above, the function created is called here to facilitate the labeling in the new RDD.

#print the new RDD.
print("This is the RDD which displays labels based on how each number in the original data fits into this program's phase-of-life definitions:")
print(MinorAdultSeniorDataRDD_Transformed.collect())
print()

#Here, we are using the countByValue action to determine the count of each such label mentioned above.
CountByCategory = MinorAdultSeniorDataRDD_Transformed.countByValue()

print("Here is the count of each phase-of-life label:")
#By definition, countByValue returns a Python dictionary of (value, count) pairs, so we will print such here.
print(CountByCategory)
print()

#As mentioned above, because seniors are considered a kind of adult I am using a lambda function inside of this filter transformation to filter out all those in the original RDD which are less than 18 as per the instructions.
AdultsOnlyRDD = MinorAdultSeniorDataRDD.filter(lambda x: x >= 18)

print("Here is the a list of all adult ages:")
#I am using the collect action here to return all elements in the RDD created just above as a clean and printable Python list.
print(AdultsOnlyRDD.collect())
print()

#Moving onto the second phase of the assignment, I am creating the list of strings as specified by the instructions here.
WordDataToProcessOriginalData = ["love this product", "not worth the price", "highly recommend", "do not buy", "amazing quality", "very bad experience"]

#Once again, I must parallelize the raw list of data into an RDD.
WordDataToProcessOriginalDataRDD = sc.parallelize(WordDataToProcessOriginalData)

#Now, I must get the count of each word as per the instructions, first using a flatMap transformation inside of which is a lambda operation that separates each substring throughout the original data based on a space character and then applying a count action at the end to retrieve the number of distinct substrings (which, in the context of this assignment, are words).
WordDataToProcessOriginalDataRDD_WordCount = WordDataToProcessOriginalDataRDD.flatMap(lambda line: line.split(" ")).count()

print("This is the total count of words in the data provided:")
#Printing the total count of words here.
print(WordDataToProcessOriginalDataRDD_WordCount)
print()

#Now, I am retrieving the frequency of each distinct word found in the data by once again using a flatMap transformation to split up each individual word, then using a map transformation to create pairs in a "(word, 1)" format as specified in the instructions, and finally using the reduceByKey transformation to determine the frequency of each word with a lambda function that adds up all occurrences of identical words.
WordDataToProcessOriginalDataRDD_WordFrequencies = (WordDataToProcessOriginalDataRDD.flatMap(lambda phrase: phrase.split()).map(lambda word: (word.lower(), 1)).reduceByKey(lambda a, b: a + b))

#Use the collect action again to create an iterable list for the sake of looping through each word instance in the RDD.
CollectedResults = WordDataToProcessOriginalDataRDD_WordFrequencies.collect()
print("Here is the occurrence of each word found in the data:")
for word, count in CollectedResults:
    #Format the print statement to retain the "(word, 1)" pair format.
    print("(" + f"'{word}', {count}" + ")")

print()

#Create a set of strings to act as the collection of words to keep following the filter executed below in line with the instructions.
WordsToFilterFor = {"love", "recommend", "amazing", "quality", "highly"}

#Using the filter transformation with a lambda function that extracts the first (denoted by "pair[0]") element of the key-value pair in the RDD previously created, because we are filtering by word not by its attached frequency which instead would be the 2nd element of each key-value pair.
SelectedWords_NewRDD = WordDataToProcessOriginalDataRDD_WordFrequencies.filter(lambda pair: pair[0] in WordsToFilterFor)

print("This is what the pairs should look like after filtering out every word except for the select few we specified:")
#Once again, format the print statement to retain the "(word, 1)" pair format as we loop through each item to be kept from the now filtered version of the RDD.
for word, count in SelectedWords_NewRDD.collect():
    print("(" + f"'{word}', {count}" + ")")

print()

#Moving into the third and final phase of the assignment, I have created a list to serve as the raw data.
StringAndNumberPairRawData = [("hat", 25), ("shirt", 40), ("hat", 30), ("shoes", 80), ("shirt", 20)]

#Once again, parallelize the data into an RDD.
StringAndNumberPairRDD = sc.parallelize(StringAndNumberPairRawData)

#Use the reduceByKey transformation once more to determine total revenue per product, adding together numbers that correspond to identical 1st elements in the key-value pair associations. I also decided to order the totals in descending order for the sake of print display.
RevenuePerProductRDD = StringAndNumberPairRDD.reduceByKey(lambda x, y: x + y).sortBy(lambda x: x[1], ascending=False)

print("This is the total revenue per product, shown in descending revenue order:")
#Once again, use collect to print the results properly.
print(RevenuePerProductRDD.collect())
print()

#Finally, use the max action to find the highest grossing product as specified by the instructions. The lambda function being used here focuses on the second element of each key-value pair (denoted by "x[1]"), since that is the revenue item for each pair.
HighestGrossingProduct = RevenuePerProductRDD.max(key=lambda x: x[1])
print("Here is the highest grossing product:")
print(HighestGrossingProduct)
print()
