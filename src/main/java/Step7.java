import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.HashMap;

import org.apache.hadoop.io.Text;

public class Step7 {
    private static final boolean DEBUG = false;

    public static String iterable_to_string(Iterable<Text> values) {
        String str = "";
        for (Text val : values)
            str += val.toString() + " * ";
        return str;
    }

    //INPUT => path \t word,slot,mi# 0@p,WORD , SLOT , mi .... 
    //OUTPUT => KEY = path1@path2       VALUE = word,slot,mi,p1/p2
    public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            if (DEBUG) if (DEBUG) System.err.println("DEBUG: Step7 Mapper input value: " + value.toString());
// X N nsubj V a d V from N Y
            // great,X,10.096174938443138#death,Y,7.904857653592706#
            // Input format:
            // path \t word,slot,mi# 0@otherPath
            String[] parts = value.toString().split("\t");
            if(parts.length < 2) {
                if (DEBUG) if (DEBUG) System.err.println("WARNING bug: Step7 Mapper skipping malformed input: " + value.toString());
return;
            }
            String resourcePath = parts[0];
            String[] entries = parts[1].split("#");
            System.err.println(
                    "DEBUG: Step7 Mapper split resourcePath: " + resourcePath + ", entries count: " + entries.length);

            for (String eb : entries) {
                if (DEBUG) if (DEBUG) System.err.println("DEBUG: Step7 Mapper entry: " + eb);
}
            // otherPath -> position (0 / 1)
            HashMap<String, String> comparisonPaths = new HashMap<>();

            for (String entry : entries) {
                if (entry.contains("@")) {
                    if (DEBUG) if (DEBUG) System.err.println("DEBUG: Step7 Mapper found comparison entry: " + entry);
String[] split = entry.split("@");
                    comparisonPaths.put(split[1], split[0]);
                }
            }
            if (comparisonPaths.isEmpty()) {
                if (DEBUG) if (DEBUG) System.err.println("DEBUG: No comparison paths found for resourcePath: " + resourcePath);
}
            for (String comparePath : comparisonPaths.keySet()) {
                String position = comparisonPaths.get(comparePath);

                System.err.println("DEBUG: Step7 Mapper processing comparisonPath: " +
                        comparePath + " with position: " + position);
                for (String entry : entries) {
                    if (DEBUG) if (DEBUG) System.err.println("DEBUG: Step7 Mapper examining entry: " + entry);
if (entry.contains("@")) {
                        continue;
                    }
                    System.err.println("DEBUG: Mapper about to emit: key=" +
                            comparePath + "@" + resourcePath + " value=" + entry);
                    if ("0".equals(position)) {

                        context.write(
                                new Text(comparePath + "@" + resourcePath),
                                new Text(entry + ",1"));
                    } else if ("1".equals(position)) {
                        context.write(
                                new Text(resourcePath + "@" + comparePath),
                                new Text(entry + ",0"));
                    }
                }
            }
        }
    }
//INPUT => p1@p2 [word,slot,mi,p1/p2 , WORD 2 , SLOT , MI , P1/P2 .... ]
//OUTPUT => p1 p2    similarity
    public static class ReducerClass extends Reducer<Text, Text, Text, Text> {

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            System.err.println(
                    "DEBUG: Step7 Reducer input key: " + key.toString() + ", values:" + (values));
            // p1@p2 word,slot,mi,p1/p2
            // word -> MI
            HashMap<String, Double> p1SlotX = new HashMap<>();
            HashMap<String, Double> p1SlotY = new HashMap<>();
            HashMap<String, Double> p2SlotX = new HashMap<>();
            HashMap<String, Double> p2SlotY = new HashMap<>();

            for (Text value : values) {
                if (DEBUG) if (DEBUG) System.err.println("DEBUG: Step7 one value Reducer processing value: " + value.toString());
String[] fields = value.toString().split(",");

                String word = fields[0];
                String slot = fields[1];
                double mi = Double.parseDouble(fields[2]);
                String pathIndex = fields[3];

                boolean isFirstPath = pathIndex.equals("0");
                boolean isSlotX = slot.equals("X");

                if (isFirstPath) {
                    if (isSlotX)
                        p1SlotX.put(word, mi);
                    else
                        p1SlotY.put(word, mi);
                } else {
                    if (isSlotX)
                        p2SlotX.put(word, mi);
                    else
                        p2SlotY.put(word, mi);
                }
            }

            double sumP1x = sumValues(p1SlotX);
            double sumP1y = sumValues(p1SlotY);
            double sumP2x = sumValues(p2SlotX);
            double sumP2y = sumValues(p2SlotY);

            double sharedX = sharedSum(p1SlotX, p2SlotX);
            double sharedY = sharedSum(p1SlotY, p2SlotY);

            double denX = sumP1x + sumP2x;
            double denY = sumP1y + sumP2y;

            // If either side has no informative features or no shared evidence, similarity is 0.
            if (!(denX > 0.0) || !(denY > 0.0) || !(sharedX > 0.0) || !(sharedY > 0.0)) {
                return;
            }

            double similarity = Math.sqrt((sharedX / denX) * (sharedY / denY));
            if (Double.isNaN(similarity) || Double.isInfinite(similarity) || !(similarity > 0.0)) {
                return;
            }

            String[] paths = key.toString().split("@");
            context.write(new Text(paths[0] + " " + paths[1]), new Text(String.valueOf(similarity)));

        }

        /**
         * Computes the sum of all numeric values stored in a map.
         *
         * <p>
         * This method is used to calculate the total mutual information (MI)
         * for a specific path and slot.
         * </p>
         *
         * @param map a mapping from words to their MI values
         * @return the sum of all values in the map
         */
        private double sumValues(HashMap<String, Double> map) {
            double sum = 0;
            for (double v : map.values())
                sum += v;
            return sum;
        }

        /**
         * Computes the shared sum of values between two maps.
         *
         * <p>
         * Only keys that appear in both maps are considered.
         * For each shared key, the values from both maps are added
         * to the final sum.
         * </p>
         *
         * <p>
         * This method is used to measure overlap between two paths
         * for a specific slot.
         * </p>
         *
         * @param a the first word-to-MI map
         * @param b the second word-to-MI map
         * @return the sum of values for keys common to both maps
         */
        private double sharedSum(HashMap<String, Double> a, HashMap<String, Double> b) {
            double sum = 0;
            for (String key : a.keySet()) {
                if (b.containsKey(key)) {
                    sum += a.get(key) + b.get(key);
                }
            }
            return sum;
        }
    }

    // public static class ReducerClass extends Reducer<Text, Text, Text, Text> {
    // @Override
    // public void reduce(Text key, Iterable<Text> values, Context context) throws
    // IOException, InterruptedException {
    // // p1@p2 word,slot,mi,p1/p2
    // HashMap<String,Double> firstPathSlotX = new HashMap<String,Double>();
    // HashMap<String,Double> firstPathSlotY = new HashMap<String,Double>();
    // HashMap<String,Double> secondPathSlotX = new HashMap<String,Double>();
    // HashMap<String,Double> secondPathSlotY = new HashMap<String,Double>();
    // try {
    // for(Text val : values) {
    // String[] myVals = val.toString().split(",");
    // if(myVals[3].equals("0")) //add every quadruplet to the proper map (according
    // to which path and slot)
    // if(myVals[1].equals("X"))
    // firstPathSlotX.put(myVals[0], Double.parseDouble(myVals[2]));
    // else
    // firstPathSlotY.put(myVals[0], Double.parseDouble(myVals[2]));
    // else
    // if(myVals[1].equals("X"))
    // secondPathSlotX.put(myVals[0], Double.parseDouble(myVals[2]));
    // else
    // secondPathSlotY.put(myVals[0], Double.parseDouble(myVals[2]));
    // }

    // double sumP1x = 0;
    // double sumP1y = 0;
    // double sumP2x = 0;
    // double sumP2y = 0;
    // double sharedSumX = 0;
    // double sharedSumY = 0;

    // for(double v : firstPathSlotX.values()) //calculate the sigmas of
    // sim(slot1,slot2)
    // sumP1x += v;
    // for(double v : firstPathSlotY.values())
    // sumP1y += v;
    // for(double v : secondPathSlotX.values())
    // sumP2x += v;
    // for(double v : secondPathSlotY.values())
    // sumP2y += v;

    // for(String item : firstPathSlotX.keySet())
    // if(secondPathSlotX.containsKey(item))
    // sharedSumX = sharedSumX + firstPathSlotX.get(item) +
    // secondPathSlotX.get(item);
    // for(String item : firstPathSlotY.keySet())
    // if(secondPathSlotY.containsKey(item))
    // sharedSumY = sharedSumY + firstPathSlotY.get(item) +
    // secondPathSlotY.get(item);
    // double sim = Math.sqrt(( (sharedSumX) / (sumP1x + sumP2x) ) * ( (sharedSumY)
    // / (sumP1y + sumP2y) ));
    // //calculate similarity between paths
    // String[] twoPaths = key.toString().split("@");
    // if(sim != 0)
    // context.write(new Text(twoPaths[0] + " " + twoPaths[1]), new Text("" + sim));
    // }
    // catch (Exception e) {
    // e.printStackTrace();
    // }
    // }
    // }

    public static class PartitionerClass extends Partitioner<Text, Text> {

        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            return Math.abs(((key.toString().hashCode()) % numPartitions));
        }
    }

}
