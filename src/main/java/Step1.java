import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.io.File;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;

/*
Raw dependency parses
   ↓
Step1: extract (path, slot, word) counts + |*,slot,*|
   ↓
Step2: compute |p,slot,*|
   ↓
Step3: compute |*,slot,w|
   ↓
Step4: compute MI(p,slot,w)
   ↓
Step5: build feature vector per path
   ↓
Step6: join features with test path-pairs
   ↓
Step7: compute DIRT similarity 
*/

/**
 * Step1: Initial MapReduce job for extracting dependency path patterns.
 * 
 * PURPOSE:
 * This is the first step in building a DIRT-like (Discovery of Inference Rules
 * from Text) system.
 * It processes dependency-parsed sentences to extract meaningful linguistic
 * paths between subjects and objects.
 * 
 * INPUT FORMAT:
 * Each line contains: <lemma>\t<biarc>\t<count>
 * Example: "bear war/NN/nsubj/2 bear/VBP/ccomp/0 laddie/NN/dobj/2 15"
 * Where biarc format is: word/POS/dependency/head_index
 * 
 * OUTPUT FORMAT:
 * Key: "*,slot,*" (grouped by slot type like nsubj, dobj)
 * Value: "path,slot,word,count,x_word,y_word"
 * 
 * WORKFLOW:
 * 1. MAPPER: Filters & validates dependency structures
 * 2. MAPPER: Builds abstract paths (e.g., "X cause Y", "X in collision of Y")
 * 3. REDUCER: Aggregates counts for each path/slot/word combination
 * 4. OUTPUT: Normalized patterns ready for similarity calculation in Step2
 */



// Step1 extracts dependency paths from parsed sentences.
// For each valid path, it emits two records:
// one for Slot X and one for Slot Y.
// It also computes |*,slot,*| (total slot frequency).
public class Step1 {
    private static final boolean DEBUG = false;

    // Input => dependency-parsed sentences
    // Output => (path, slot, word, count, x, y) tuples grouped by slot

    public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {
        // List of auxiliary/helping verbs to filter out (they don't carry semantic
        // meaning)
        private static final Set<String> AUX_VERBS = new HashSet<>(Arrays.asList(
                "am", "is", "are", "was", "were", "be", "been",
                "have", "has", "had", "do", "does", "did"));/// baned word list

        // Valid Part-of-Speech tags we accept in paths
        String[] valid_relation = { "IN", "TO", "JJ", "JJR", "JJS", "NN", "NNS", "NNP", "NNPS", "PRP", "PRP$", "RB",
                "RBR",
                "RBS", "VB", "VBD", "VBG", "VBN", "VBP", "VBZ", "WRB", };

        public HashSet<String> valid_relations = new HashSet<>(Arrays.asList(valid_relation));

        //INPUT => BIARC 

        // OUTPUT =>    KEY: *,slotX,*  VALUE: path,slotX,word,count,x_word,y_word
         //             KEY: *,slotY,*  VALUE: path,slotY,word,count,x_word,y_word
        @Override
        protected void map(LongWritable key, Text value, Context context) {
            try {

                String[] parts = value.toString().split("\t");
                String lemma = parts[0];
                String biarcStr = parts[1];
                int count = Integer.parseInt(parts[2]);
                // FILTERS
                if (!startsWithLetter(lemma) || AUX_VERBS.contains(lemma))
                    return;

                if (!isValidVerb(lemma))
                    return;
                String[] biarc = biarcStr.split(" ");
                int subjIdx = findByDep(biarc, "subj");
                int objIdx = findByDep(biarc, "obj");
                int rootIdx = findRoot(biarc);

                // FILTER
                if (subjIdx == -1 || objIdx == -1 || rootIdx == -1)
                    return;

                if (!noCharacters(biarc))
                    return;

                if (isValidVerb(lemma) && startsWithLetter(lemma) && isHeadVerb(biarc) && hasTwoNounsMinimum(biarc)
                        && hasSubjObj(biarc) && noCharacters(biarc) &&
                        isValidOrder(biarc)) {
                    DependencyGraphNode subj = new DependencyGraphNode(biarc[subjIdx]);
                    DependencyGraphNode root = new DependencyGraphNode(getFirstHeadIndex(biarc));
                    DependencyGraphNode obj = new DependencyGraphNode(biarc[objIdx]);

                    // FILTER
                    if (!root.pos.startsWith("VB"))
                        return;
                    if (!isNoun(subj.pos) || !isNoun(obj.pos))
                        return;

                    String[] concretePath = buildPath(biarc); // [path, x, slotx, y, sloty]

                    // FILTER
                    if (concretePath == null)
                        return;

                    String absPath = makeAbstractPath(concretePath[0]);

                    // Normalize predicate string to match the test set format.
                    absPath = normalizeAbstractPath(absPath, lemma);

                    String key1 = absPath + "," + concretePath[2] + "," + concretePath[1] + "," + count + ","
                            + concretePath[1]
                            + "," + concretePath[3];
                    String key2 = absPath + "," + concretePath[4] + "," + concretePath[3] + "," + count + ","
                            + concretePath[1]
                            + "," + concretePath[3];

                    /// DEBUGE
                    if (DEBUG)
                        System.err.println("-----------------------------------------------");
                    if (DEBUG)
                        System.err.println("InPUT PROCESSING DEBUG:");
                    if (DEBUG)
                        System.err.println("INPUT: " + value.toString());
                    if (DEBUG)
                        System.err.println("EMIT KEY: " + ("*," + concretePath[2] + ",*") + " VALUE: " + key1);
                    if (DEBUG)
                        System.err.println("EMIT KEY: " + ("*," + concretePath[4] + ",*") + " VALUE: " + key2);
                    if (DEBUG)
                        System.err.println("-----------------------------------------------");
                    /// ------------------
                    context.write(new Text("*," + concretePath[2] + ",*"), new Text(key1)); // *,slotX,* p, slotX, X,
                                                                                            // count,
                                                                                            // x,
                    context.write(new Text("*," + concretePath[4] + ",*"), new Text(key2)); // *,slotY,* p, slotY, Y,
                                                                                            // count,
                                                                                            // x,
                    // y

                } else {
                    if (DEBUG)
                        System.err.println("FILTERED OUT INPUT: " + value.toString());
                }
            } catch (Exception e) {
                e.printStackTrace();
            }

        }

        /**
         * Checks if biarc has valid order for my implementation, valid is path of kind:
         * X [IN,TO]? verb [IN/TO]? Y
         * 
         * @param biarc
         * @return
         */
        private boolean isValidOrder(String[] biarc) {
            int subjIdx = findIndex("subj", biarc);
            int objIdx = findIndex("obj", biarc);
            if ((objIdx == -1) || (subjIdx == -1))
                return false;

            DependencyGraphNode subj = new DependencyGraphNode(biarc[subjIdx]);
            DependencyGraphNode obj = new DependencyGraphNode(biarc[objIdx]);
            List<String> tmp = new LinkedList<String>();
            boolean flag = true;

            int idx = obj.head;
            while (flag) {
                DependencyGraphNode tmpNode = new DependencyGraphNode(biarc[idx - 1]);
                tmp.add(biarc[idx - 1]);
                idx = tmpNode.head;
                if (idx == 0)
                    flag = false;
            }

            for (int i = 0; i < tmp.size(); i++) {
                String[] parts = tmp.get(i).split("/");
                if (parts[0].equalsIgnoreCase(subj.word) && parts[1].equalsIgnoreCase(subj.pos))
                    return false;
            }
            return true;
        }

        private boolean hasTwoNounsMinimum(String[] biarc) {
            int c = 0;
            for (int i = 0; i < biarc.length; i++) {
                String[] parts = biarc[i].split("/");
                if (parts[1].startsWith("NN") || parts[1].startsWith("PRP"))
                    c++;
            }

            if (c >= 2)
                return true;
            else
                return false;
        }

        private boolean isHeadVerb(String[] biarc) {
            String[] head = getFirstHeadIndex(biarc);
            if (head[1].startsWith("VB"))
                return true;
            return false;
        }

        private String stemWord(String word) {
            if (word == null || word.isEmpty())
                return "";

            Stemmer s = new Stemmer();
            // The instructions state: forcing lower case must be done outside the Stemmer
            String lowerWord = word.toLowerCase();

            // Add characters of the word to the stemmer
            for (char c : lowerWord.toCharArray()) {
                s.add(c);
            }

            // Perform the stemming
            s.stem();

            // Return the result
            return s.toString();
        }

        /**
         * Validates if two Part-of-Speech tags are within the allowed valid_relations
         * set.
         * 
         * @param s1 First POS tag.
         * 
         * @param s2 Second POS tag.
         * @return true if both tags are valid.
         */
        private boolean isValidRelation(String s1, String s2) {
            return ((valid_relations.contains(s1)) && (valid_relations.contains(s2)));
        }

        /**
         * Searches for a specific dependency relation (subj or obj) index in the biarc
         * array.
         * 
         * @param objSubj The dependency string to look for (e.g., "subj").
         * @param biarc   Array of dependency node strings.
         * @return Index in biarc array, or -1 if not found.
         */
        private int findIndex(String objSubj, String[] biarc) {
            String[] parts = {};
            for (int i = 0; i < biarc.length; i++) {
                parts = biarc[i].split("/");
                if (parts[3].equals("0"))
                    continue;
                if (parts[2].contains(objSubj))
                    return i;
            }
            return -1;
        }

        /**
         * Navigates the dependency tree from subject/object to root to construct a
         * linguistic path.
         * 
         * @param biarc The array of dependency nodes.
         * @return String array containing [path, x_word, x_slot, y_word, y_slot].
         */
        private String[] buildPath(String[] biarc) {
            String resultPath = "";
            String[] fivePack = new String[5];
            List<DependencyGraphNode> path = new LinkedList<DependencyGraphNode>();
            List<DependencyGraphNode> tmpObj = new LinkedList<DependencyGraphNode>();
            boolean flag = true;
            int subjIndex = findIndex("subj", biarc);
            int objIndex = findIndex("obj", biarc);

            if ((subjIndex == -1) || (objIndex == -1))
                return fivePack;

            DependencyGraphNode subject = new DependencyGraphNode(biarc[subjIndex]);
            DependencyGraphNode root = new DependencyGraphNode(getFirstHeadIndex(biarc)); // we need to add this node
                                                                                          // manually to the lists,
            // both WHILE loops stop when they detect this node
            DependencyGraphNode obj = new DependencyGraphNode(biarc[objIndex]);

            path.add(subject);

            DependencyGraphNode prev = subject;
            DependencyGraphNode curr;
            while (flag) {
                curr = new DependencyGraphNode(biarc[prev.head - 1]);
                if (isInOrToNode(curr))
                    curr.modefier = prev;
                if (isValidRelation(prev.pos, curr.pos) && (curr.head != 0))
                    path.add(curr);
                if (curr.head == 0) {
                    flag = false;
                    break;
                }
                prev = curr;
            }

            tmpObj.add(obj);

            flag = true;
            prev = obj;
            while (flag) {
                curr = new DependencyGraphNode(biarc[prev.head - 1]);
                if (isInOrToNode(curr))
                    curr.modefier = prev;
                if (isValidRelation(prev.pos, curr.pos) && (curr.head != 0))
                    tmpObj.add(curr);
                if (curr.head == 0) {
                    flag = false;
                    break;
                }
                prev = curr;
            }

            path.add(root);
            for (int i = tmpObj.size() - 1; i > -1; i--)
                path.add(tmpObj.get(i));

            if (path.size() < 3)
                return fivePack;

            for (int i = 0; i < path.size(); i++) {
                DependencyGraphNode currNode = path.get(i);
                if (isInOrToNode(currNode)) {
                    resultPath += getTagType(path.get(i - 1).pos) + "::" + currNode.word + ":"
                            + getTagType(path.get(i + 1).pos) + "-";
                    continue;
                }
                if (currNode.head == 0) {
                    DependencyGraphNode tmp = path.get(i - 1);
                    DependencyGraphNode tmp2 = path.get(i + 1);
                    if (!isInOrToNode(tmp))
                        resultPath += getTagType(tmp.pos) + ":" + tmp.dep + ":" + getTagType(currNode.pos) + "-";
                    resultPath += currNode.word + "-";
                    if (!isInOrToNode(tmp2))
                        resultPath += getTagType(currNode.pos) + ":" + tmp2.dep + ":" + getTagType(tmp2.pos);
                    continue;
                }

            }

            fivePack[0] = resultPath.substring(0, resultPath.length() - 1);
            fivePack[1] = stemWord(subject.word); // Stem the X-filler
            fivePack[2] = slotFinder(resultPath, "X");
            fivePack[3] = stemWord(obj.word); // Stem the Y-filler
            fivePack[4] = slotFinder(resultPath, "Y");

            return fivePack;

        }

        /**
         * Identifies the root node of the dependency tree (head index 0).
         * 
         * @param biarc Array of node strings.
         * @return The split parts of the root node.
         */
        private String[] getFirstHeadIndex(String[] biarc) {
            String[] parts = {};
            for (int i = 0; i < biarc.length; i++) {
                parts = biarc[i].split("/");
                if (parts[3].equals("0"))
                    return parts;
            }
            return parts;
        }

        /**
         * Simplifies POS tags to general categories used in DIRT research.
         * 
         * @param str The original POS tag.
         * @return "V" for Verb, "N" for Noun, "AJ" for Adjective, "AD" for Adverb.
         */
        private String getTagType(String str) {
            if (str.startsWith("VB"))
                return "V";
            if (str.startsWith("NN") || str.startsWith("PRP"))
                return "N";
            if (str.startsWith("JJ"))
                return "AJ"; // adjective
            if (str.startsWith("RB"))
                return "AD"; // adverb
            // if(str.equalsIgnoreCase("IN") || str.equalsIgnoreCase("TO"))
            // return "T";

            return "N";
        }

        /**
         * Traverses the tree from a given index up to the root.
         * 
         * @param biarc The array of dependency nodes.
         * @param idx   Starting index.
         * @return List of DIRTNodes from leaf to root.
         */
        private List<DependencyGraphNode> climb(String[] biarc, int idx) {
            List<DependencyGraphNode> res = new ArrayList<>();
            DependencyGraphNode cur = new DependencyGraphNode(biarc[idx]);
            res.add(cur);
            while (cur.head != 0) {
                cur = new DependencyGraphNode(biarc[cur.head - 1]);
                res.add(cur);
            }
            return res;
        }

        /**
         * checks if the given DIRTNode is an IN / TO node
         * 
         * @param node The DIRTNode to check.
         * @return true if the node is a prepositional type.
         */
        private boolean isInOrToNode(DependencyGraphNode node) {
            if (node.pos.equalsIgnoreCase("TO") || node.pos.equalsIgnoreCase("IN"))
                return true;
            return false;
        }

        /**
         * Validates if a path list concludes at the root of the tree.
         * 
         * @param path List of DIRTNodes.
         * @return true if the last node is the root.
         */
        private boolean endsAtRoot(List<DependencyGraphNode> path) {
            return path.get(path.size() - 1).head == 0;
        }

        /**
         * Extracts the dependency relation tag (slot) associated with X or Y from the
         * path string.
         * 
         * @param path The constructed path string.
         * @param slot "X" or "Y".
         * @return The relation string for that slot.
         */
        private String slotFinder(String path, String slot) {
            String[] parts = path.split("-");
            for (int i = 0; i < parts.length; i++)
                if (!parts[i].contains(":"))
                    if (slot.equalsIgnoreCase("X"))
                        return parts[i - 1];
                    else
                        return parts[i + 1];
            return "";
        }

        /**
         * Generates a string representation of a list of nodes.
         * 
         * @param nodes List of nodes in the path.
         * @return Encoded path string.
         */
        private String encodePath(List<DependencyGraphNode> nodes) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < nodes.size(); i++) {
                DependencyGraphNode n = nodes.get(i);

                if (n.pos.equals("IN") || n.pos.equals("TO")) {
                    sb.append(getType(nodes.get(i - 1)))
                            .append("::").append(n.word).append("::")
                            .append(getType(nodes.get(i + 1))).append("-");
                } else if (n.head == 0) {
                    sb.append(n.word).append("-");
                } else {
                    sb.append(getType(n)).append(":")
                            .append(n.dep).append(":")
                            .append(getType(parent(nodes, i))).append("-");
                }
            }
            return sb.substring(0, sb.length() - 1);
        }

        /**
         * Returns the next node in the list as the parent.
         */
        private DependencyGraphNode parent(List<DependencyGraphNode> nodes, int i) {
            return nodes.get(i + 1);
        }

        /**
         * Finds a node index by matching the dependency relation name.
         * 
         * @param biarc   Array of node strings.
         * @param depName Dependency name to search (e.g., "obj").
         * @return Index in biarc or -1.
         */
        private int findByDep(String[] biarc, String depName) {
            for (int i = 0; i < biarc.length; i++) {
                DependencyGraphNode n = new DependencyGraphNode(biarc[i]);
                if (n.dep.contains(depName) && n.head != 0)
                    return i;
            }
            return -1;
        }

        private boolean isValidVerb(String str) {
            return (!AUX_VERBS.contains(str));
        }

        /**
         * Returns yes if the word token in the biarc doesn't contain weird characters
         * 
         * @param biarc
         * @return
         */
        private boolean noCharacters(String[] biarc) {
            String[] parts = {};
            for (int i = 0; i < biarc.length; i++) {
                parts = biarc[i].split("/");
                if (parts[0].contains(":") || parts[0].contains("-") || parts[0].contains(",") || parts[0].contains("@")
                        || parts[0].contains("!"))
                    return false;
            }
            return true;
        }

        /**
         * checks if biarc has subject & object (OTHER THAN THE head_index 0 itself,
         * <p>
         * I concluded that from checking MANY MANY inputs, u can refer to tester.java)
         * 
         * @param biarc
         * @return true if the biarc has subject & object other than the head_index 0
         *         node
         */
        private boolean hasSubjObj(String[] biarc) {
            String[] parts = {};
            boolean flagSubj = false;
            boolean flagObj = false;
            for (int i = 0; i < biarc.length; i++) {
                parts = biarc[i].split("/");
                if (parts[3].equals("0")) // I don't wanna count the head_node
                    continue;
                if (parts[2].contains("subj"))
                    flagSubj = true;
                if (parts[2].contains("obj"))
                    flagObj = true;
            }
            return (flagSubj && flagObj);
        }

        /**
         * Locates the root index in the biarc array.
         * 
         * @param biarc Array of node strings.
         * @return Index of the root.
         */
        private int findRoot(String[] biarc) {
            for (int i = 0; i < biarc.length; i++) {
                DependencyGraphNode n = new DependencyGraphNode(biarc[i]);
                if (n.head == 0)
                    return i;
            }
            return -1;
        }

        /**
         * Filters out strings that don't start with a lowercase letter (e.g.,
         * punctuation).
         */
        private boolean startsWithLetter(String s) {
            return s.length() > 0 && Character.isLowerCase(s.charAt(0));
        }

        /**
         * Checks if the POS tag represents a Noun or Pronoun.
         */
        private boolean isNoun(String pos) {
            return pos.startsWith("NN") || pos.startsWith("PRP");
        }

        /**
         * Helper to get general type (V, N, AJ, AD) for a DIRTNode.
         */
        private String getType(DependencyGraphNode n) {
            if (n.pos.startsWith("VB"))
                return "V";
            if (isNoun(n.pos))
                return "N";
            if (n.pos.startsWith("JJ"))
                return "AJ";
            if (n.pos.startsWith("RB"))
                return "AD";
            return "N";
        }

        /**
         * Standardizes a path string by removing non-alphabetic characters and adding
         * X/Y markers.
         */
        private String makeAbstractPath(String path) {
            String result = "X ";
            String[] parts = path.split("-");
            for (int i = 0; i < parts.length; i++) {
                if (parts[i].contains("::")) {
                    result += (parts[i].split("::")[1]).split(":")[0] + " ";
                    continue;
                }
                if (parts[i].contains(":"))
                    continue;
                if (!parts[i].contains(":"))
                    result += parts[i] + " ";
            }

            result += "Y";
            return result;
        }

        /**
         * Normalizes the abstract predicate string so it matches the test-set format.
         * We mainly ensure:
         * - whitespace is normalized
         * - the verb token in the predicate is replaced by the lemma (base form) from
         * the input
         *
         * Examples:
         * "X accompanied by Y" -> "X accompany by Y" (if lemma="accompany")
         * "X causing Y" -> "X cause Y" (if lemma="cause")
         */
        private String normalizeAbstractPath(String absPath, String lemma) {
            if (absPath == null)
                return null;
            absPath = absPath.trim().replaceAll("\\s+", " ");
            if (lemma == null || lemma.isEmpty())
                return absPath;

            String[] toks = absPath.split(" ");
            if (toks.length < 3)
                return absPath;

            // Replace the first non-marker, non-preposition token after "X" with the lemma
            // (the root verb is usually the first content token in our representation).
            java.util.Set<String> PREPS = new java.util.HashSet<>(java.util.Arrays.asList(
                    "in", "on", "at", "by", "with", "to", "from", "for", "of", "as", "into", "onto",
                    "over", "under", "between", "among", "through", "during", "before", "after",
                    "around", "without", "within", "about"));

            for (int i = 1; i < toks.length - 1; i++) {
                if ("X".equals(toks[i]) || "Y".equals(toks[i]))
                    continue;
                if (PREPS.contains(toks[i]))
                    continue;
                toks[i] = lemma.toLowerCase();
                break;
            }
            return String.join(" ", toks);
        }

        private String findSlot(String path, String slot) {
            String[] parts = path.split("-");
            for (int i = 0; i < parts.length; i++)
                if (!parts[i].contains(":"))
                    return slot.equals("X") ? parts[i - 1] : parts[i + 1];
            return "";
        }
    }

    /**
     * Reducer aggregates the counts of specific path/slot/word combinations across
     * the cluster.
     */
    public static class ReducerClass
            extends Reducer<Text, Text, Text, Text> {

                //INPUT => KEY: *,slot,*  VALUE: [path,slot,word,count,x_word,y_word ....PATH_N... ]
                //OUTPUT => KEY: path,slot,word,count,x_word,y_word  VALUE: |*,slot,*|
        @Override
        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            long sum = 0;

            // spill all values to local disk instead of keeping them in RAM
            File tmp = File.createTempFile("step1-values-", ".txt");
            try (BufferedWriter bw = new BufferedWriter(new FileWriter(tmp))) {

                for (Text val : values) {
                    String s = val.toString();
                    bw.write(s);
                    bw.newLine();

                    // value format: p,slot,w,count,x,y
                    // count is at index 3
                    String[] parts = s.split(",");
                    long c = Long.parseLong(parts[3].trim());
                    sum += c;
                }
            }

            // now we know the final slot total (f(*,slot,*)) = sum
            try (BufferedReader br = new BufferedReader(new FileReader(tmp))) {
                String line;
                while ((line = br.readLine()) != null) {
                    context.write(new Text(line), new Text(Long.toString(sum)));
                }
            } finally {
                // cleanup
                if (!tmp.delete())
                    tmp.deleteOnExit();
            }
        }
    }

    public static class Combiner
            extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text k, Iterable<Text> v, Context c)
                throws IOException, InterruptedException {
            int sum = 0;
            for (Text t : v)
                sum += Integer.parseInt(t.toString().split(",")[3]);
            c.write(k, new Text(String.valueOf(sum)));
        }
    }

    public static class PartitionerClass extends Partitioner<Text, Text> {
        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            return Math.abs(((key.toString().split(",")[1].hashCode() % numPartitions)));
        }
    }

    /**
     * Internal representation of a word in a dependency tree.
     */
    static class DependencyGraphNode {
        String word;
        String pos;
        String dep;
        int head;
        public DependencyGraphNode modefier;

        /**
         * Constructs a node by parsing a slash-separated string (word/pos/dep/head).
         */
        DependencyGraphNode(String token) {
            String[] parts = token.split("/");
            this.word = parts[0];
            this.pos = parts[1];
            this.dep = parts[2];
            try {
                this.head = Integer.parseInt(parts[3]);
            } catch (Exception e) {
                this.head = 0;
                if (DEBUG)
                    System.err.println("Error parsing head index: " + token);
            }
        }

        /**
         * Constructs a node from a pre-split array of parts.
         */
        public DependencyGraphNode(String[] parts) {
            this.word = parts[0];
            this.pos = parts[1];
            this.dep = parts[2];
            try {
                this.head = Integer.parseInt(parts[3]);
            } catch (Exception e) {
                this.head = 0;
                if (DEBUG)
                    System.err.println("Error parsing head index: " + String.join("/", parts));
            }
        }
    }

}