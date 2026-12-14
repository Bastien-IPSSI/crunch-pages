import sys
from pyspark import SparkConf, SparkContext

MASTER = "spark://spark-master:7077"

jour = sys.argv[1]
conf = SparkConf().setAppName(f"pages_fr_{jour}").setMaster(MASTER)
sc = SparkContext(conf=conf)

lignes = sc.textFile(f"/work/data/pageviews/{jour}/*.gz")

def parse(ligne):
    champs = ligne.split(" ")
    if len(champs) != 4:
        return []                                   
    projet, page, vues, _ = champs
    if projet not in ("fr", "fr.m") or page == "-" or ":" in page:
        return []
    try:
        return [(page, int(vues))]
    except ValueError:
        return []

pages = lignes.flatMap(parse).cache()                

# Q1 : pages distinctes
q1 = pages.keys().distinct().count()

# Q2 : total des vues
q2 = pages.values().sum()

# Q3 : top 10 (desktop + mobile + toutes les heures)
par_page = pages.reduceByKey(lambda a, b: a + b)
q3 = par_page.takeOrdered(10, key=lambda kv: -kv[1])

# Q4 : vues par nombre de mots du titre (séparateur "_")
q4 = (pages.map(lambda kv: (len(kv[0].split("_")), kv[1]))
           .reduceByKey(lambda a, b: a + b)
           .sortByKey()
           .collect())

print(f"Q1 pages distinctes : {q1}")
print(f"Q2 vues totales     : {q2}")
print("Q3 top 10 :")
for i, (p, v) in enumerate(q3, 1):
    print(f"  {i:2d}. {p} : {v}")
print("Q4 vues par nombre de mots :")
for n, v in q4:
    print(f"  {n} mot(s) : {v}")

sc.stop()