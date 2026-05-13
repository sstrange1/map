import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Movie {

    // Mapper Class
    public static class MovieMapper
            extends Mapper<Object, Text, Text, FloatWritable> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            // Skip header
            if (line.startsWith("userId"))
                return;

            String[] fields = line.split(",");

            if (fields.length == 4) {

                String movieId = fields[1];
                float rating =
                        Float.parseFloat(fields[2]);

                // Emit MovieId -> Rating
                context.write(
                        new Text(movieId),
                        new FloatWritable(rating)
                );
            }
        }
    }

    // Reducer Class
    public static class MovieReducer
            extends Reducer<Text, FloatWritable,
                            Text, Text> {

        public void reduce(Text key,
                           Iterable<FloatWritable> values,
                           Context context)
                throws IOException, InterruptedException {

            float total = 0;
            int count = 0;

            for (FloatWritable val : values) {

                total += val.get();
                count++;
            }

            float average =
                    total / count;

            String result =
                    "AverageRating="
                    + average
                    + ", TotalRatings="
                    + count;

            context.write(key,
                    new Text(result));
        }
    }

    // Driver Class
    public static void main(String[] args)
            throws Exception {

        Configuration conf =
                new Configuration();

        Job job = Job.getInstance(conf,
                "Movie Recommendation");

        job.setJarByClass(Movie.class);

        job.setMapperClass(MovieMapper.class);
        job.setReducerClass(MovieReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(FloatWritable.class);

        FileInputFormat.addInputPath(job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(job,
                new Path(args[1]));

        System.exit(
                job.waitForCompletion(true)
                ? 0 : 1);
    }
}