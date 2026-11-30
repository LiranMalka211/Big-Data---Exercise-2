import sys
from pyspark import SparkContext, SparkConf


def extract_words(line: str) -> list[str]:
    # Remove commas/dots from the end of each word before checking it
    words = (token.rstrip(".,") for token in line.split())
    # Keep only words made entirely of letters
    return [word for word in words if word.isalpha()]

def longer_word(a: str, b: str) -> str:
    return max(a, b, key=lambda word: (len(word), word))
    
if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longest_word <input_folder>", file=sys.stderr)
        sys.exit(1)

    conf = SparkConf().setAppName("python-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])
    longest_word = text_file.flatMap(extract_words).reduce(longer_word)

    print("--------------------------------------------")
    print("The longest word is:", longest_word, "with length:", len(longest_word))
    print("--------------------------------------------")
