package com.mapreduce.netflix;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class CountryRatingJob {

    public static class CRMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text outKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line == null || line.isEmpty()) return;
            if (line.startsWith("show_id")) return;

            String[] parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
            if (parts.length < 12) return;

            String country = parts[5].replace("\"","").trim(); // country
            String rating  = parts[8].replace("\"","").trim(); // rating
            if (rating.isEmpty()) rating = "UNRATED";
            if (country.isEmpty()) {
                outKey.set("UNKNOWN|" + rating);
                ctx.write(outKey, ONE);
                return;
            }

            String[] countries = country.split("\\s*,\\s*");
            for (String c : countries) {
                if (c == null) continue;
                String normC = c.trim();
                if (normC.isEmpty()) continue;
                outKey.set(normC + "|" + rating);
                ctx.write(outKey, ONE);
            }
        }
    }

    public static class CRReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        public void reduce(Text key, Iterable<IntWritable> vals, Context ctx) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : vals) sum += v.get();
            ctx.write(key, new IntWritable(sum));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "country_rating_dist");

        job.setJarByClass(CountryRatingJob.class);
        job.setMapperClass(CRMapper.class);
        job.setReducerClass(CRReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));   // CSV
        FileOutputFormat.setOutputPath(job, new Path(args[1])); // dir vazio

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
