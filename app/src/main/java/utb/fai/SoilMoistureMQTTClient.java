package utb.fai;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu.
 *
 * Veskera prace se zarizenimi a sdilenym stavem probiha v jedinem vlakne
 * planovace, takze neni potreba dalsi synchronizace.
 */
public class SoilMoistureMQTTClient {

    private static final long HUMIDITY_PERIOD_SECONDS = 10;
    private static final long IRRIGATION_DURATION_SECONDS = 30;
    private static final long CONNECT_RETRY_MILLIS = 500;

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    // naplanovane automaticke zastaveni zavlahy
    private ScheduledFuture<?> autoStop;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     *
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        try {
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID, new MemoryPersistence());
            client.setCallback(new MqttCallbackExtended() {
                @Override
                public void connectComplete(boolean reconnect, String serverURI) {
                    // po prvnim pripojeni se prihlasuje primo start()
                    if (reconnect) {
                        scheduler.execute(SoilMoistureMQTTClient.this::subscribe);
                    }
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String command = new String(message.getPayload(), StandardCharsets.UTF_8).trim();
                    scheduler.execute(() -> handleCommand(command));
                }

                @Override
                public void connectionLost(Throwable cause) {
                    System.err.println("Connection lost: " + cause.getMessage());
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });
            connect();
        } catch (MqttException e) {
            throw new IllegalStateException("Cannot create MQTT client", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }

        subscribe();
        scheduler.scheduleAtFixedRate(this::sendHumidity, 0, HUMIDITY_PERIOD_SECONDS, TimeUnit.SECONDS);
    }

    // opakuje pokusy o pripojeni, dokud broker nebezi
    private void connect() throws InterruptedException {
        MqttConnectOptions options = new MqttConnectOptions();
        options.setCleanSession(true);
        options.setAutomaticReconnect(true);

        while (!client.isConnected()) {
            try {
                client.connect(options);
            } catch (MqttException e) {
                System.err.println("Cannot connect to broker: " + e.getMessage());
                Thread.sleep(CONNECT_RETRY_MILLIS);
            }
        }
    }

    private void subscribe() {
        try {
            client.subscribe(Config.TOPIC_IN);
        } catch (MqttException e) {
            System.err.println("Cannot subscribe: " + e.getMessage());
        }
    }

    private void handleCommand(String command) {
        switch (command) {
            case Config.REQUEST_GET_HUMIDITY:
                sendHumidity();
                break;
            case Config.REQUEST_GET_STATUS:
                sendStatus();
                break;
            case Config.REQUEST_START_IRRIGATION:
                startIrrigation();
                break;
            case Config.REQUEST_STOP_IRRIGATION:
                stopIrrigation();
                break;
            default:
                // nezname prikazy se ignoruji
                break;
        }
    }

    private void sendHumidity() {
        if (humiditySensor.hasFault()) {
            sendFault(FaultType.HUMIDITY_SENSOR_FAULT);
            return;
        }

        float humidity = humiditySensor.readRAWValue();
        if (humiditySensor.hasFault()) {
            sendFault(FaultType.HUMIDITY_SENSOR_FAULT);
            return;
        }

        publish(Config.RESPONSE_HUMIDITY + ";" + humidity);
    }

    private void startIrrigation() {
        if (!irrigationSystem.hasFault() && !irrigationSystem.isActive()) {
            irrigationSystem.activate();
        }
        if (irrigationSystem.hasFault()) {
            sendFault(FaultType.IRRIGATION_SYSTEM_FAULT);
            return;
        }

        // kazdy uspesny start obnovi casovac
        cancelAutoStop();
        autoStop = scheduler.schedule(this::stopIrrigation, IRRIGATION_DURATION_SECONDS, TimeUnit.SECONDS);
        sendStatus();
    }

    private void stopIrrigation() {
        cancelAutoStop();
        if (!irrigationSystem.hasFault() && irrigationSystem.isActive()) {
            irrigationSystem.deactivate();
        }
        sendStatus();
    }

    private void cancelAutoStop() {
        if (autoStop != null) {
            autoStop.cancel(false);
            autoStop = null;
        }
    }

    // odesle aktualni stav zavlahy, pri poruse misto nej chybovou zpravu
    private void sendStatus() {
        if (irrigationSystem.hasFault()) {
            sendFault(FaultType.IRRIGATION_SYSTEM_FAULT);
            return;
        }
        String state = irrigationSystem.isActive() ? "irrigation_on" : "irrigation_off";
        publish(Config.RESPONSE_STATUS + ";" + state);
    }

    private void sendFault(FaultType fault) {
        publish(Config.RESPONSE_FAULT + ";" + fault);
    }

    private void publish(String payload) {
        try {
            client.publish(Config.TOPIC_OUT, payload.getBytes(StandardCharsets.UTF_8), 0, false);
        } catch (MqttException e) {
            System.err.println("Cannot publish '" + payload + "': " + e.getMessage());
        }
    }

}
