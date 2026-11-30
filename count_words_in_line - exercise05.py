import sys
import re
from pyspark import SparkContext, SparkConf

WORD_RE = re.compile(r"[^\W\d_]+(?:['’][^\W\d_]+)*")

def extract_words(line: str) -> list[str]:
    return WORD_RE.findall(line)

def longer_line(a: tuple[str,int], b: tuple[str,int]) -> tuple[str,int]:
    return max(a, b, key=lambda pair: (pair[1], pair[0]))
    
if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longest_word <input_folder>", file=sys.stderr)
        sys.exit(1)

    conf = SparkConf().setAppName("count-words-in-line")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])
    longest_line = text_file.map (lambda line: (line, len(extract_words(line))))\
                            .reduce(longer_line)

    print("--------------------------------------------")
    print("The longest line is:", longest_line[0])
    print("number of words:", longest_line[1])
    print("--------------------------------------------")
