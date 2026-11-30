import re
import sys
from pyspark import SparkContext, SparkConf

PUNCTUATION_RE = re.compile(r"[^\w\s]")

def extract_words(line: str) -> list[str]:
    cleaned_line = PUNCTUATION_RE.sub("", line.lower())
    return cleaned_line.split() 

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-word-count")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])
    counts = text_file.flatMap(extract_words) \
             .map(lambda word: (word, 1)) \
             .reduceByKey(lambda a, b: a + b).cache()
    
    distinct_counter_words = counts.count()
    list = counts.takeOrdered(40, key = lambda x: -x[1])
    print("--------------------------------------------")
    print(*list, sep="\n")
    print("the number of distinct words in files is:", distinct_counter_words)
    print("--------------------------------------------")
