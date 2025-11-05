package com.mapreduce.netflix;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class GenreCountJob {

    public static class GenreMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text outKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line == null || line.isEmpty()) return;
            if (line.startsWith("show_id")) return;

            String[] parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
            if (parts.length < 12) return;

            String listedIn = parts[10].replace("\"","").trim(); // listed_in
            if (listedIn.isEmpty()) return;

            String[] genres = listedIn.split("\\s*,\\s*");
            for (String g : genres) {
                if (g == null) continue;
                String norm = g.trim();
                if (norm.isEmpty()) continue;
                outKey.set(norm);
                ctx.write(outKey, ONE);
            }
        }
    }

    public static class GenreReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        public void reduce(Text key, Iterable<IntWritable> vals, Context ctx) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : vals) sum += v.get();
            ctx.write(key, new IntWritable(sum));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "genre_count");

        job.setJarByClass(GenreCountJob.class);
        job.setMapperClass(GenreMapper.class);
        job.setReducerClass(GenreReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));   // CSV
        FileOutputFormat.setOutputPath(job, new Path(args[1])); // dir vazio

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
