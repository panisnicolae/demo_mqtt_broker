# __MQTT 5 Broker__




![alt_text](images/img5.png "image_tooltip")


## __Descriere generală__

Protocolul MQTT (Message Queuing Telemetry Transport) este un protocol de transport al mesajelor construit pe arhitectura TCP/IP și bazat pe modelul de comunicare de tip publish/subscribe. A fost dezvoltat în anul 1999 de Andy Stanford-Clark (IBM) și Arlen Nipper pentru a permite schimbul eficient de date în medii cu resurse limitate, cum ar fi sistemele industriale sau rețelele de comunicație prin satelit.

Scopul principal al MQTT este de a permite transmiterea fiabilă a datelor folosind cât mai puține resurse de rețea și energie. Un aspect important al acestui protocol este separarea completă dintre entitățile care publică mesaje (publishers) și cele care le primesc (subscribers), comunicarea fiind mediată printr-un broker central. Această arhitectură simplifică dezvoltarea sistemelor IoT și permite scalarea facilă a rețelelor.



## __2.Ce este un Broker MQTT__

__Brokerul MQTT__ este elementul central al arhitecturii _publish/subscribe_. Acesta:



* primește toate mesajele publicate de clienți (publishers);
* filtrează mesajele în funcție de topic;
* identifică abonații relevanți (subscribers);

Pe lângă gestionarea fluxului de mesaje, brokerul are roluri esențiale în:



* autentificarea și autorizarea clienților,
* menținerea sesiunilor active,
* monitorizarea conexiunilor,
* asigurarea calității serviciului (QoS),
* gestionarea erorilor sau reconectărilor.




## __3. Modelul Publish / Subscribe__

Modelul _Publish/Subscribe_ implică trei componente principale:



* __Publisher__ – trimite mesaje către broker pe un anumit _topic_;
* __Subscriber__ – se abonează la unul sau mai multe _topicuri_ și primește automat mesajele aferente;
* __Broker__ – acționează ca intermediar între publishers și subscribers




## __4. Etapele conexiunii__



1. __Inițierea conexiunii:__ clientul trimite un pachet <span style="text-decoration:underline;">CONNECT</span> către broker.
2. __Confirmarea conexiunii:__ brokerul răspunde cu un pachet <span style="text-decoration:underline;">CONNACK</span> care conține codul de stare (acceptare/refuz).
3. __Transmiterea mesajelor:__ clientul trimite pachete <span style="text-decoration:underline;">PUBLISH</span>, specificând _topic_, _payload_ și _nivelul QoS_.
4. __Distribuirea mesajelor:__ brokerul identifică abonații topicului și le transmite mesajele corespunzătoare.

    


![alt_text](images/img1.webp "image_tooltip")





![alt_text](images/img2.png "image_tooltip")



## __5. Mecanismul Keep Alive__


### __Definiție__

Mecanismul __Keep Alive__ menține conexiunea activă între client și broker, prevenind apariția conexiunilor _half-open_ cauzate de erori de rețea sau întreruperi.


### __Funcționare__

La stabilirea conexiunii, clientul specifică un interval Keep Alive (în secunde), reprezentând perioada maximă permisă fără activitate.

Dacă în acest timp nu este transmis niciun pachet MQTT, clientul trimite <span style="text-decoration:underline;">PINGREQ</span>, iar brokerul răspunde cu <span style="text-decoration:underline;">PINGRESP</span>, confirmând conexiunea.

Aceste pachete nu conțin payload.


### __Deconectare automată__



* Dacă brokerul nu primește niciun pachet în intervalul de Keep Alive, atunci închide conexiunea.
* Dacă clientul <span style="text-decoration:underline;">nu primește PINGRESP</span>, atunci <span style="text-decoration:underline;">închide conexiunea</span> și încearcă o reconectare.


### __Rolul mecanismului__



* Detectează rapid deconectările neintenționate;
* Eliberează resursele pentru clienții inactivi;
* Asigură o comunicare fiabilă între dispozitive IoT.

![alt_text](images/img6.svg "image_tooltip")

## __6. Mecanismul Last Will__



__Last Will__ permite trimiterea automată a unui mesaj predefinit în cazul în care un client MQTT se deconectează în mod neașteptat (de exemplu, fără trimiterea pachetului _DISCONNECT_).

Mesajul este publicat de broker către topicul specificat în momentul conectării.

Caracteristici:



* Este un mesaj MQTT obișnuit, cu _topic_, _QoS_ și _payload_;
* Este configurat de client la stabilirea conexiunii;
* Este utilizat în următoarele cazuri:
    * clientul este deconectat de mecanismul Keep Alive;
    * clientul nu trimite pachetul _DISCONNECT_;
    * brokerul închide conexiunea din cauza unei erori de protocol.



![alt_text](images/img3.png "image_tooltip")




## __7.Quality of Service (QoS)__



![alt_text](images/img4.png "image_tooltip")


__QoS__

QoS este un acronim pentru Quality of Service. Acest mecanism tratează modul în care mesajele sunt transmise și primite. În MQTT există trei niveluri de transmitere: QoS 0, QoS 1, QoS 2, fiecare având un mod specific de implementare.

__QoS 0__

Nivelul minim este QoS 0 și se poate defini prin "cel mult o dată". Acesta ne asigură că mesajul publicat de către publisher este transmis cel mult o dată subscriberilor. În esență, acesta transmite o singură data pachetul ce conține informația și nu se așteaptă confirmarea primirii.

__QoS 1__

Nivelul 1 al QoS-ului ne asigură că mesajul transmis ajunge la subscriberi cel puțin o dată. Contrar lui QoS 0 aici se așteaptă confirmarea primirii. În cazul MQTT 3.1.1 dacă nu se primește un mesaj de confirmare într-un timp rezonabil, acesta este retransmis, apărând dezavantajul duplicării mesajelor. În schimb, o dată cu apariția lui MQTT v5 s-a ajuns la concluzia că retrimiterea mesajului nu este cea mai bună variantă deoarece pot apărea aglomerări de pachete. Conceptul de "cel puțin o dată" încă este respectat, dar in loc de retransmitere mesajului, acum brokerii și clienții retrimit pachete speciale.

__QoS 2__

QoS 2 este cel mai înalt nivel de serviciu din MQTT. Acest nivel garantează că fiecare mesaj este primit o singură dată de către destinatari. QoS 2 este cel mai sigur, dar și cel mai lent nivel de calitate a serviciului. Când un receptor primește un pachet PUBLISH de la un expeditor, acesta procesează mesajul de publicare și îi confirmă expeditorului cu un pachet PUBREC. Dacă expeditorul nu primește pachetul PUBREC de la receptor, acesta trimite din nou pachetul PUBLISH cu un steag duplicat (DUP) până când primește o confirmare.

Expeditorul stochează pachetul PUBREC de la receptor și răspunde cu un pachet PUBREL.

După ce receptorul primește pachetul PUBREL, acesta răspunde cu un pachet PUBCOMP. Până când receptorul finalizează procesarea și trimite pachetul PUBCOMP înapoi expeditorului, acesta stochează o referință la identificatorul pachetului PUBLISH original. Acest pas este important pentru a evita procesarea mesajului a doua oară.

## __8.Structura Proiectului__

- **`server.py`**: Modulul principal care implementează serverul MQTT5. Gestionează conexiunile clienților, interacțiunea cu aceștia și comunicarea cu baza de date.

- **`gui.py`**: Interfața grafică a brokerului MQTT. Aceasta permite pornirea și oprirea serverului, afișează lista clienților conectați, mesajele transmise, evenimentele serverului și alte informații utile pentru administrare și depanare..

- **`db.py`**: Modulul dedicat gestionării bazei de date SQLite. Conține funcții pentru autentificarea clienților, inserarea sau actualizarea informațiilor, precum și operații privind logarea conexiunilor și a evenimentelor serverului.

- **`decoder.py`**: Implementează clasa `MQTTDecoder`, care este utilizată pentru decodificarea pachetelor MQTT primite de la clienți, cum ar fi `CONNECT`, `PINGREQ` și `DISCONNECT`.

- **`packet_creator.py`**: Conține funcțiile necesare pentru crearea pachetelor MQTT, cum ar fi `CONNACK`, `PINGRESP` și `DISCONNECT`, ce sunt trimise ca răspuns către clienți.

## __Structura unui pachet:__
![alt_text](images/MQTT-Standard-Packet.jpg "image_tooltip")


![alt_text](images/diarama_mqtt.png "image_tooltip")

## __Dependențe:__

- Python 3.x
- Biblioteca `socket` (inclusă nativ în Python)
- Biblioteca `struct` (inclusă nativ în Python)
- Biblioteca `PyQt5` pentru interfața grafică
- SQLite
  
 \
 \
Bibliografia

https://www.hivemq.com/mqtt/mqtt-5/

https://docs.oasis-open.org/mqtt/mqtt/v5.0/mqtt-v5.0.html

https://www.embedded.net.ua/#!mqtt 



