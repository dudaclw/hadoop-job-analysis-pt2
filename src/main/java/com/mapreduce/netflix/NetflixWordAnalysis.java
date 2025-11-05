package com.mapreduce.netflix;

import java.io.IOException;
import java.util.*;
import java.util.regex.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class NetflixWordAnalysis {

    // =============================== Mapper
    public static class MapForNetflix extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text word = new Text();

        private static final Pattern PUNCT = Pattern.compile("[^a-zA-Z0-9\\s]");

    // alerta blocão de stopwords
        private static final Set<String> STOPWORDS = new HashSet<>(Arrays.asList(
                "a","about","above","after","again","against","all","am","an","and","any","are","aren't","as","at",
                "be","because","been","before","being","below","between","both","but","by",
                "can","cannot","can't","could","couldn't", "did","didn't","do","does","doesn't","doing","don't",
                "down","during", "each","few","for","from","further", "had","hadn't","has","hasn't","have","haven't","having",
                "he","he'd","he'll","he's","her","here", "here's","hers","herself","him","himself","his","how",
                "how's", "i","i'd","i'll","i'm","i've","if","in","into","is","isn't","it","it's","its","itself",
                "just", "let's", "me","more","most","mustn't","my","myself", "no","nor","not","now",
                "of","off","on","once","only","or","other","ought","our","ours","ourselves","out","over","own",
                "same","she","she'd","she'll","she's","should","shouldn't","so","some","such", "than",
                "that","that's","the","their","theirs","them","themselves","then","there","there's",
                "these","they","they'd","they'll","they're","they've","this","those","through","to","too",
                "under","until","up","very", "was","wasn't","we","we'd","we'll","we're","we've","were","weren't",
                "what","what's","when", "when's","where","where's","which","while","who","who's","whom","why",
                "why's","with","won't", "would","wouldn't", "you","you'd","you'll","you're","you've","your",
                "yours","yourself","yourselves", "also","after","before","once","again","further","here","there","why"
        ));


        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line == null || line.isEmpty()) return;
            if (line.startsWith("show_id")) return;

            // split CSV
            String[] parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
            if (parts.length < 12) return;

            String rawTitle = parts[2];
            String rawDesc  = parts[11];

            String title = rawTitle == null ? "" : rawTitle.replace("\"","").trim();
            String description = rawDesc == null ? "" : rawDesc.replace("\"","").trim();

            if (title.isEmpty() || description.isEmpty()) return;

            // filtro de sanidade para evitar cast
            if (title.contains(",") || title.matches(".*\\d.*")) return;

            String type = parts[1] == null ? "" : parts[1].replace("\"","").trim();
            if (!type.equals("Movie") && !type.equals("TV Show")) return;

            String cast = parts[4] == null ? "" : parts[4].replace("\"","").trim();

            // outro filtro de sanidade para evitar elenco como título
            if (!cast.isEmpty() && cast.toLowerCase(Locale.ROOT).contains(title.toLowerCase(Locale.ROOT))) {
                return;
            }

            // normalização
            String norm = PUNCT.matcher(description.toLowerCase(Locale.ROOT)).replaceAll(" ");
            String[] tokens = norm.split("\\s+");

            int count = 0;
            for (String t : tokens) {
                if (t == null) continue;
                t = t.trim();
                if (t.isEmpty()) continue;

                // remover possessivo inglês
                if (t.endsWith("'s")) t = t.substring(0, t.length() - 2);

                // filtrar tokens muito curtos
                if (t.length() < 3) continue;
                if (t.matches("^\\d+$")) continue;

                if (STOPWORDS.contains(t)) continue;

                word.set(t);
                ctx.write(word, ONE);
                count++;
            }

            if (count > 0) {
                ctx.write(new Text("DESC_LENGTH:" + title), new IntWritable(count));
                ctx.write(new Text("TOTAL_WORDS"), new IntWritable(count));
                ctx.write(new Text("TOTAL_DESCRIPTIONS"), ONE);
            }
        }
    } // <--------- fim da classe MapForNetflix ----------------

    // =============================== Reducer
    public static class ReduceForNetflix extends Reducer<Text, IntWritable, Text, IntWritable> {

        private final Map<String, Integer> descLengths = new HashMap<>();
        private final Map<String, Integer> wordFreq = new HashMap<>();
        private int totalWords = 0;
        private int totalDescriptions = 0;

        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context ctx) throws IOException, InterruptedException {
            String k = key.toString();
            int sum = 0;
            for (IntWritable v : values) sum += v.get();

            if (k.startsWith("DESC_LENGTH:")) {
                descLengths.put(k.substring("DESC_LENGTH:".length()), sum);
            } else if ("TOTAL_WORDS".equals(k)) {
                totalWords += sum;
            } else if ("TOTAL_DESCRIPTIONS".equals(k)) {
                totalDescriptions += sum;
            } else {
                wordFreq.put(k, sum);
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            // títulos com descrição extrema
            String longest = "";
            String shortest = "";
            int maxLen = Integer.MIN_VALUE;
            int minLen = Integer.MAX_VALUE;

            for (Map.Entry<String,Integer> e : descLengths.entrySet()) {
                int len = e.getValue();
                if (len > maxLen) { maxLen = len; longest = e.getKey(); }
                if (len < minLen) { minLen = len; shortest = e.getKey(); }
            }

            if (maxLen != Integer.MIN_VALUE) {
                ctx.write(new Text("\n=== TITULO DESCRIÇÃO MAIS LONGA: ===\n" + longest), new IntWritable(maxLen));
            }
            if (minLen != Integer.MAX_VALUE) {
                ctx.write(new Text("\n=== TITULO DESCRIÇÃO MAIS CURTA:===\n" + shortest), new IntWritable(minLen));
            }

            // ranking de palavras
            List<Map.Entry<String,Integer>> list = new ArrayList<>(wordFreq.entrySet());
            list.sort(Map.Entry.comparingByValue());

            ctx.write(new Text("\n=== TOP 5 MENOS REPETIDAS ==="), new IntWritable(0));
            for (int i = 0; i < Math.min(5, list.size()); i++) {
                Map.Entry<String,Integer> e = list.get(i);
                ctx.write(new Text(e.getKey()), new IntWritable(e.getValue()));
            }

            ctx.write(new Text("\n=== TOP 5 MAIS REPETIDAS ==="), new IntWritable(0));
            for (int i = list.size() - 1; i >= Math.max(list.size() - 5, 0); i--) {
                Map.Entry<String,Integer> e = list.get(i);
                ctx.write(new Text(e.getKey()), new IntWritable(e.getValue()));
            }

            // totais e média
            ctx.write(new Text("\n=== TOTAL PALAVRAS===\n"), new IntWritable(totalWords));
            ctx.write(new Text("\n=== TOTAL DESCRIÇÕES ===\n"), new IntWritable(totalDescriptions));
            if (totalDescriptions > 0) {
                ctx.write(new Text("\n=== MÉDIA PALAVRAS POR DESCRIÇÃO ===\n"), new IntWritable(totalWords / totalDescriptions));

            }
        }
    }

    // =============================== main
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "netflix_word_analysis");

        job.setJarByClass(NetflixWordAnalysis.class);
        job.setMapperClass(MapForNetflix.class);
        job.setReducerClass(ReduceForNetflix.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));    // CSV
        FileOutputFormat.setOutputPath(job, new Path(args[1]));  // diretório vazio

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
