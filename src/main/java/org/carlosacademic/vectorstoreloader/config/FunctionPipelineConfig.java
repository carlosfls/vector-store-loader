package org.carlosacademic.vectorstoreloader.config;

import org.carlosacademic.vectorstoreloader.model.GameTitle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.document.Document;
import org.springframework.ai.reader.tika.TikaDocumentReader;
import org.springframework.ai.transformer.splitter.TokenTextSplitter;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.Resource;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Defining a function pipeline with is responsible for:
 * -Get the documents
 * -Split the documents into smaller chunks
 * -Determine the title of the document via AI
 * -Add the document to the vector database (Qdrant)
 */
@Configuration
public class FunctionPipelineConfig {

    private final Logger logger = LoggerFactory.getLogger(FunctionPipelineConfig.class);

    @Value("classpath:/promptTemplates/nameOfTheGame.st")
    Resource nameOfTheGameTemplateResource;

    /**
     * Document reader
     * Reads documents from byte arrays using Tika
     */
    @Bean
    public Function<Flux<byte[]>, Flux<Document>> documentReader() {
        return resourceFlux -> resourceFlux
                .map(fileBytes ->
                        new TikaDocumentReader(new ByteArrayResource(fileBytes))
                                .get()
                                .getFirst()

                ).subscribeOn(Schedulers.boundedElastic());
    }


    /**
     * The splitter
     * We need to split the document into a smaller chunk
     * We cannot pass the entire document into the context
     */
    @Bean
    public Function<Flux<Document>, Flux<List<Document>>> splitter() {
        var splitter = new TokenTextSplitter();
        return documentFlux -> documentFlux
                .map(input -> splitter.apply(List.of(input)))
                .subscribeOn(Schedulers.boundedElastic());
    }


    /**
     * Determines the title of the document chunk via chat client
     * We pass the document text to the chat client and get the title back
     * If the title cant be found return an empty list and not store the document.
     *
     */
    @Bean
    public Function<Flux<List<Document>>, Flux<List<Document>>> titleDeterminer(ChatClient.Builder chatClientBuilder) {
        var chatClient = chatClientBuilder.build();

        return documentListFlux -> documentListFlux
                .map(documents -> {
                    if (!documents.isEmpty()){
                        var firstDocument = documents.getFirst();

                        // Give the chant client the document it searches for the game title inside if exist set it tot eh document
                        if (firstDocument.getText()!=null) {
                            var documentTitle = chatClient.prompt()
                                    .user(promptUserSpec -> promptUserSpec
                                            .text(nameOfTheGameTemplateResource)
                                            .param("document", firstDocument.getText())
                                    )
                                    .call()
                                    .entity(GameTitle.class);

                            //If it cannot find the title return UNKNOWN and return an empty list
                            if (Objects.requireNonNull(documentTitle).title().equals("UNKNOWN")) {
                                logger.warn("Could not determine the title of the game cannot add them to the vector store");
                                documents = Collections.emptyList();
                                return documents;
                            }

                            logger.info("Title of the game is {}", documentTitle.title());
                            documents = documents.stream()
                                    .peek(document -> {
                                        document.getMetadata().put("gameTitle", documentTitle.getNormalizedTitle());
                                    }).toList();

                            return documents;
                        }
                    }

                    return documents;
                });
    }


    /**
     * Consumes documents; adds them to the vector store
     * Accepts a Flux of documents and saves them to the vector store
     * The vector store is the interface with the functions to add the document in to the vector database
     */
    @Bean
    public Consumer<Flux<List<Document>>> vectorStoreConsumer(VectorStore vectorStore){
        return documentFlux -> documentFlux
                .doOnNext(documents -> {
                    logger.info("Adding {} documents to the vector store", documents.size());

                    vectorStore.add(documents);

                    logger.info("Added {} documents to the vector store", documents.size());
                })
                .subscribe();
    }
}
