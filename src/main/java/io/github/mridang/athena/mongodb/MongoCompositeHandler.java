package io.github.mridang.athena.mongodb;

import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;

/** The Lambda entry point, which serves both metadata and record requests. */
public class MongoCompositeHandler extends CompositeHandler {

  /** Creates the handler from the environment of the Lambda function. */
  public MongoCompositeHandler() {
    super(new MongoMetadataHandler(System.getenv()), new MongoRecordHandler(System.getenv()));
  }
}
